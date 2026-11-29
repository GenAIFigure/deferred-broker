# deferred-broker

A small HTTP service that sends LLM work to the discounted deferred tiers of OpenAI (Responses API background requests with a `2h` or `8h` completion window) and Google (Interactions API with `service_tier: "deferred"`), picks the cheapest tier that still meets your deadline, polls the vendor until the turn is done, and reports list-price savings from the usage the vendor returns.

Why: deferred tiers cost 30 to 50 percent less than standard processing, but each vendor has its own request fields, status names, follow-up rules and time targets. The broker hides that behind one job API with a fixed state machine, keeps all state in SQLite, and sends a signed webhook when a job needs you.

Version 1.2.0. OpenAI completion windows are a public beta; see [Limits](#limits).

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
| `max_output_tokens` | At most `BROKER_MAX_OUTPUT_TOKENS`, `422` above it; the cap is sent when omitted |
| `webhook_url` | Optional, `https` only, checked against private networks (see [Security notes](#security-notes)). A URL with control characters, or one that httpx cannot parse, gets `422` |
| `metadata` | Up to 16 string pairs |
| `tools` | Optional list of at most 128 tool declarations in the vendor's own format, sent on every turn |
| `vendor_options` | Optional extra create fields, allowlisted per provider (see [Vendor calls](#vendor-calls)), sent on every turn |

`tools` and `vendor_options` need a named provider; with `auto` they get `422`. They are fixed per job: `/continue` cannot change them. The fake provider accepts `tools` and ignores them, and accepts no `vendor_options` key.

A tool call with an OpenAI function tool:

```sh
curl -s -X POST localhost:8080/jobs \
  -H "Authorization: Bearer $BROKER_API_TOKEN" -H 'content-type: application/json' \
  -d '{"provider": "openai", "model": "gpt-6.2-astra", "input": "What does item 42 cost?",
       "tier": "2h", "max_output_tokens": 800,
       "tools": [{"type": "function", "name": "get_price", "description": "Price of an item",
                  "parameters": {"type": "object", "properties": {"item": {"type": "string"}},
                                 "required": ["item"], "additionalProperties": false},
                  "strict": true}],
       "vendor_options": {"tool_choice": "auto", "parallel_tool_calls": false}}'
```

When the model calls the tool, the turn ends and the job moves to `requires_action`; the turn's `tool_calls` list each call with `call_id`, `name` and `arguments`. Answer with `tool_results` on [`/continue`](#continue-post-jobsidcontinue).

Optional header `Idempotency-Key` (1 to 255 characters): the key is stored with the job and is unique. A repeat with the same key returns the existing job with `200` instead of submitting again, whatever its state (also `submitting`, or `failed` with an unknown outcome or a vendor `5xx`), with one exception. When the vendor refused the create with a definite `4xx` (so it started nothing), the key is released: the failed job stays on record without it, and a retry with the same key submits again. The body of a repeat is not compared with the first one; use a new key for a new request.

`202` returns the job with `tier`, `decision` (why this tier), `deadline`, `worst_case_finish` (now plus target hours times turns) and `estimated`. For the request above:

```json
{"standard_cost_usd": "0.032048", "tier_cost_usd": "0.019229", "savings_usd": "0.012819",
 "savings_pct": 40.0, "note": null,
 "token_estimate": {"input_tokens_per_turn": 6, "output_tokens_per_turn": 800, "turns": 1,
   "method": "input: characters / 4 (rough heuristic); output: max_output_tokens as an upper bound; one turn is priced, then multiplied by turns_expected; no cache or thinking tokens assumed"}}
```

`422` when the request is invalid or no tier of the requested providers meets the deadline; the message names the fastest option, for example `no tier meets the deadline (4.0h for 1 turn(s)); fastest option is openai/soonest with 0h per turn`. A vendor that rejects the request gives `422` (vendor 400, 404, 422), `429` (vendor 429 after the create retries) or `502` (anything else) with the sanitised vendor message. A vendor create that has not answered within 150 seconds in total, an unexpected adapter error, and a `2xx` create answer the broker cannot use (no id, not JSON) all give `502` saying the outcome is unknown, because the vendor may have started the turn. The job is written in state `submitting` before the vendor call, so in each of these cases it stays stored as `failed` with the same message in `last_error`.

### Read a job: `GET /jobs/{id}`

```sh
curl -s localhost:8080/jobs/job_5f0c... -H "Authorization: Bearer $BROKER_API_TOKEN"
```

Returns state, `overdue`, `deadline_missed`, tier, decision, estimate, metadata, `tools`, `vendor_options`, `last_error` (sanitised), webhook delivery status, and `turns[]`, each with `vendor_id`, `state`, `vendor_status`, `output_text`, `tool_calls`, `usage`, `cost` (`standard_cost_usd`, `tier_cost_usd`, `savings_usd`, `savings_pct`, or nulls with `note: "price unknown"`), `submitted_at` and `finished_at`. Vendor keys and vendor headers are never returned.

`deadline_missed` is `false` for a job without a deadline. For a job in a final state, `requires_action` or `requires_continuation`, it is `true` when the last turn the vendor accepted finished after the deadline (a follow-up the vendor refused, or one lost to a broker stop, does not count); a job that waits for you is judged by that turn, because the broker cannot speed you up. For any other job it is `true` once the deadline has passed.

### List jobs: `GET /jobs`

```sh
curl -s 'localhost:8080/jobs?state=queued,in_progress&provider=openai&limit=20' \
  -H "Authorization: Bearer $BROKER_API_TOKEN"
```

Jobs newest first, without turns and webhook deliveries. Filters, all optional:

| Parameter | Meaning |
|---|---|
| `state` | One or more broker states, as a repeated parameter or a comma list |
| `provider` | `openai`, `google` or `fake` |
| `created_after` | RFC 3339 with a timezone, inclusive |
| `created_before` | RFC 3339 with a timezone, exclusive |
| `limit` | Page size, default 50, at most 200 |
| `cursor` | The `next_cursor` of the previous page |

The answer is `{"jobs": [...], "next_cursor": ...}`. Each item has `id`, `provider`, `model`, `tier`, `state`, `overdue`, `deadline`, `deadline_missed`, `created_at`, `updated_at`, `metadata`, `last_error` and `turns` (the number of turns). `next_cursor` is opaque and `null` on the last page; pass it as `cursor` with the same filters for the next page. An unknown state, an invalid cursor or an out-of-range limit gets `422`.

### Cancel: `POST /jobs/{id}/cancel`

```sh
curl -s -X POST localhost:8080/jobs/job_5f0c.../cancel -H "Authorization: Bearer $BROKER_API_TOKEN"
```

Forwarded to the vendor only while the job is `queued` or `in_progress`; `409` otherwise, and `409` with the vendor message when the vendor refuses. If the vendor accepts but has not finished, the job shows `cancelling` until the poller sees the outcome. A cancel can lose the race: the job then ends `completed`. A vendor cancel that has not answered after 30 seconds gives `502` and leaves the job as it was; the poller records the outcome if the vendor did cancel. While a cancel or continue holds a job, the poller does not wait for it: it polls that job again a few seconds later, so other jobs are not delayed.

### Continue: `POST /jobs/{id}/continue`

```sh
curl -s -X POST localhost:8080/jobs/job_5f0c.../continue \
  -H "Authorization: Bearer $BROKER_API_TOKEN" -H 'content-type: application/json' \
  -d '{"tool_results": [{"type": "function_call_output", "call_id": "call_abc123", "output": "{\"price\": 9.99}"}]}'
```

Starts a new turn on the same job, with the same provider, model, tier, `tools` and `vendor_options`, back to `queued`. Allowed from `requires_action` (tool results or new input), from `completed` (new `input`), and on Google from `requires_continuation` with an empty body. A resume sends the vendor's continuation token and double the previous turn's `max_output_tokens`, capped at `BROKER_MAX_OUTPUT_TOKENS`, because the vendor asks for a value higher than the tokens generated so far. When the previous turn already used the cap, the resume is refused with `409` and a message naming `BROKER_MAX_OUTPUT_TOKENS`; raise that variable to resume. Submit with a `max_output_tokens` below the cap to leave room for resumes. Each turn shows the `max_output_tokens` it was sent with; a value above `BROKER_MAX_OUTPUT_TOKENS` gets `422`. Send `input` or `tool_results`, not both. `409` from any other state. The new turn is stored as `submitting` before the vendor call and the job keeps its state until the vendor accepts it. Vendor errors map to status codes as on submit; the turn is then stored as `failed`, the job stays continuable, and the next `/continue` chains on the last turn the vendor accepted. Continue and cancel are serialised per job: a second concurrent continue waits for the first and then gets `409`, so only one vendor turn starts.

OpenAI follow-ups send `previous_response_id` and reuse exactly what the first turn sent: model, `service_tier: "default"`, background setting, window, and the `continuation_id` (`broker-<job id>`) only if the first turn had one (`turns_expected > 1`), as the vendor asks for queue priority. They send `instructions`, `tools` and `vendor_options` again, as the OpenAI function calling guide does with `previous_response_id`. Google follow-ups, a resume included, send `previous_interaction_id` with `service_tier: "deferred"`, `background: true` and `store: true`, and send `instructions`, `tools` and `vendor_options` again because Google does not carry turn-scoped fields over.

### Savings: `GET /savings?since=<RFC 3339>`

```sh
curl -s 'localhost:8080/savings?since=2026-11-01T00:00:00Z' -H "Authorization: Bearer $BROKER_API_TOKEN"
```

Totals per provider and tier: `jobs`, `turns`, `unpriced_turns`, `tokens` (input, cached input, output, thinking, tool use), `standard_cost_usd`, `actual_cost_usd` and `savings_usd`, plus `price_table_date`, `operator_price_version` (`null` without an operator price file) and a note that the figures are list-price savings from vendor usage, not invoice figures.

The report is computed from the savings ledger (see [Savings method](#savings-method)), so it stays the same after a [retention purge](#retention). `since` counts whole UTC days: the day that contains `since` and every later day. `counted_from` gives the start of that day (`null` without `since`); `since` is echoed as given. A job counts in `jobs` on the UTC day of its first billed turn, so a `since` that splits a multi-day job counts its later turns but not the job. The ledger is read in one query in a worker thread, off the event loop.

### Health: `GET /health`

No auth. Counts and ages only: never job ids, vendor ids, URLs, models, providers, tenant metadata or error text.

```json
{"status": "ok", "db": "ok",
 "poller": {"last_scan_age_seconds": 0.4, "in_flight": 2, "due": 3, "overdue": 1,
            "oldest_overdue_seconds": 740.0, "webhook_queue": 0}}
```

| Field | Meaning |
|---|---|
| `status` | `ok`, or `degraded` with HTTP `503` |
| `db` | `ok` or `unreachable` |
| `poller.last_scan_age_seconds` | Seconds since the dispatcher last completed a scan; `null` before the first scan |
| `poller.in_flight` | Vendor fetches running now |
| `poller.due` | Active turns whose poll time has passed, in flight or not |
| `poller.overdue` | Active turns past their target plus `BROKER_OVERDUE_GRACE_SECONDS` |
| `poller.oldest_overdue_seconds` | How long the most overdue turn has been overdue; `null` when none |
| `poller.webhook_queue` | Webhook deliveries still pending |

`503` when the database is unreachable, when a count query fails, or when the dispatcher has not completed a scan for longer than max(60 s, 10 x `BROKER_POLL_SCAN_SECONDS`), counted from startup before the first scan. The counts come from a snapshot at most 5 seconds old, so frequent calls never make the broker run the count queries more than once per 5 seconds; `in_flight` and `last_scan_age_seconds` are live. The counts are `null` when the database is unreachable or a count query fails; a failed count attempt is also kept for 5 seconds, so `/health` answers `503` without querying again during that time.

### API schema: `GET /openapi.json`

The OpenAPI schema of the routes, behind the bearer token like every other route. There is no docs UI.

### OpenAI webhook receiver: `POST /webhooks/openai`

Enabled only when `OPENAI_WEBHOOK_SECRET` is set (otherwise `404`). Point an OpenAI project webhook endpoint at `https://<your host>/webhooks/openai`. The broker verifies the signature over the raw body, then only schedules an immediate re-fetch of that response id through the adapter. It never takes state from the event payload. Unknown ids and other event types return `200` with `{"status": "ignored"}`; a bad or stale signature returns `400`. Duplicate deliveries are harmless because they only trigger another fetch.

## Configuration

Environment variables only. Secrets are held as `SecretStr` and never written to the database or logs.

| Variable | Default | Meaning |
|---|---|---|
| `BROKER_API_TOKEN` | required | Bearer token for the API, at least 16 characters (`openssl rand -hex 32`) |
| `BROKER_PORT` | `8080` | Host port in `compose.yaml` only; the container listens on 8080 |
| `BROKER_DB_PATH` | `broker.db` (`/data/broker.db` in the image) | SQLite file |
| `BROKER_LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` or `CRITICAL` (any case); logs are JSON lines on stdout, with redaction, also the `uvicorn` and `uvicorn.access` logs under uvicorn |
| `BROKER_MAX_OUTPUT_TOKENS` | `4096` | Cap for `max_output_tokens` per turn; a larger request value gets `422` |
| `BROKER_MAX_BODY_BYTES` | `1048576` | Largest accepted API request body (at least 1024); larger bodies get `413`. It applies before the field limits, so raise it for inputs near the 1,000,000 character limit or with long instructions |
| `BROKER_PRICE_FILE` | unset | Path of an [operator price file](#operator-price-file), read once at startup. An invalid, missing or oversized file stops startup with the problem in the message |
| `BROKER_FAKE_ENABLED` | `true` | Enable the fake provider |
| `BROKER_FAKE_SPEED` | `60` | Fake simulated seconds per wall second; also scales poll delays for fake jobs |
| `OPENAI_API_KEY` | unset | Enables the OpenAI provider |
| `OPENAI_WEBHOOK_SECRET` | unset | Enables `POST /webhooks/openai`. A `whsec_` value is checked at startup like `BROKER_WEBHOOK_SECRET` |
| `GOOGLE_PROJECT_ID` | unset | Google project; the Google provider needs this plus a credential route |
| `GOOGLE_ACCESS_TOKEN` | unset | Static OAuth access token (tests, short runs; it is not refreshed) |
| `BROKER_GOOGLE_ADC` | `false` | Use Application Default Credentials with refresh (needs the `google` extra, included in the image) |
| `BROKER_POLL_SCAN_SECONDS` | `1` | Longest time the poll dispatcher sleeps before it looks for due turns again |
| `BROKER_POLL_START_SECONDS` | `5` | Minimum first poll delay |
| `BROKER_POLL_FACTOR` | `2` | Backoff factor per unchanged poll |
| `BROKER_POLL_CAP_SECONDS` | `900` | Maximum poll delay (raised to the window-based start when that is larger) |
| `BROKER_POLL_WINDOW_FRACTION` | `0.01` | First delay is at least this fraction of the window: 72 s for 2h, 288 s for 8h, 864 s for Google 24h |
| `BROKER_POLL_CONCURRENCY` | `8` | Vendor fetches in flight at once (one per turn), 1 to 256 |
| `BROKER_POLL_MAX_NOT_FOUND` | `5` | Consecutive vendor `404` answers on a fetch after which the turn and job become `failed` |
| `BROKER_POLL_MAX_FETCH_FAILURES` | `200` | Consecutive failed fetches of any kind (at least 1) after which the turn and job become `failed`; at the default 900 s cap this is one to two days of polling |
| `BROKER_POLL_FETCH_TIMEOUT_SECONDS` | `90` | Total time one vendor fetch may take (greater than 0, at most 3600). A fetch that hits it counts as a failed fetch |
| `BROKER_OVERDUE_GRACE_SECONDS` | `1800` | A turn still running after its target plus this grace is flagged `overdue` |
| `BROKER_RETENTION_DAYS` | unset (off) | Purge finished jobs whose last update is older than this many days (greater than 0, fractions allowed). Must be at least `BROKER_WEBHOOK_MAX_AGE_SECONDS` / 86400 + 1, so 2 days with the defaults. See [Retention](#retention) |
| `BROKER_PURGE_INTERVAL_SECONDS` | `3600` | Time between purge runs (at least 60); the first run is about 30 s after startup |
| `BROKER_PURGE_BATCH` | `500` | Jobs deleted per transaction (1 to 2000); batches repeat until a short one |
| `BROKER_WEBHOOK_SECRET` | unset | Signing secret for outbound webhooks; required when a job sets `webhook_url`. `whsec_<base64>` is decoded, any other value is used as raw bytes. A `whsec_` value that is not valid base64 or holds no bytes stops startup with an error that names the variable, not the value |
| `BROKER_WEBHOOK_INCLUDE_OUTPUT` | `false` | Add `output_text` to webhook payloads |
| `BROKER_WEBHOOK_ALLOW_HTTP` | `false` | Allow `http` webhook URLs (local tests only, warns at startup) |
| `BROKER_WEBHOOK_ALLOW_PRIVATE` | `false` | Allow private, loopback and other non-public targets (local tests only, warns at startup). Link-local and cloud metadata addresses stay refused |
| `BROKER_WEBHOOK_ALLOWED_PORTS` | unset | Optional comma-separated port allowlist, ports 1 to 65535 |
| `BROKER_WEBHOOK_CONCURRENCY` | `4` | Deliveries in flight at once |
| `BROKER_WEBHOOK_TIMEOUT_SECONDS` | `5` | Total time limit for one delivery attempt, DNS lookup and connect included |
| `BROKER_WEBHOOK_MAX_ATTEMPTS` | `8` | Delivery attempts before giving up |
| `BROKER_WEBHOOK_MAX_AGE_SECONDS` | `86400` | Give up on a delivery older than this |
| `BROKER_WEBHOOK_BACKOFF_START_SECONDS` | `5` | Base of the exponential retry backoff |
| `BROKER_WEBHOOK_BACKOFF_CAP_SECONDS` | `3600` | Cap of the retry backoff |

`.env.example` lists every variable with a comment. An invalid value stops startup; the error names the variable but never echoes the rejected value.

## Tier choice

| Provider | Tier | Target per turn | Discount | Models |
|---|---|---|---|---|
| openai | `soonest` | none (0 h) | 0 | any |
| openai | `2h` | 2 h | 30 % | `gpt-6.2-astra`, `gpt-6.2-sol`, `gpt-6.1-terra`, `gpt-6-luna` |
| openai | `8h` | 8 h | 40 % | the same four |
| google | `standard` | none (0 h) | 0 | any |
| google | `deferred` | 24 h | 50 % | the 11 models on the Deferred page |
| fake | all five | mirrors the above | mirrors the above | `fake-*` |

Sources and the check date (2026-11-28) are in `src/deferred_broker/tiers.py` and `src/deferred_broker/prices.json`. An [operator price file](#operator-price-file) can add models to the `2h`, `8h` and `deferred` lists and limit which models each provider accepts.

Planning assumption: a job with `turns_expected` turns needs at most `target_hours * turns_expected` hours, because each turn starts after the previous one finished and each vendor target applies per request. Candidate tiers whose planned hours fit before the deadline compete on estimated cost; ties go to the shorter target. With `provider: auto` the candidates come from every enabled provider in the model map. The decision and its reason are stored on the job.

The estimate uses `characters / 4` for input tokens and `max_output_tokens` as the output upper bound. One turn is priced and the cost multiplied by `turns_expected`, so per-turn rules such as the `gemini-3.1-pro-preview` long-context rate apply per turn. It is a planning number, not a forecast.

## Operator price file

`BROKER_PRICE_FILE` points at a JSON file that adds or overrides model prices on top of the built-in `prices.json`, adds models to the tiers that have a fixed model list, and limits which models each provider accepts. The file is read and validated once at startup; the broker refuses to start on any problem and names it, for example `BROKER_PRICE_FILE: models[3].input_usd_per_mtok: must be a decimal string such as "2.50"`. Messages never repeat a price value. A startup log line `prices loaded` gives the versions and counts, without prices. In the container, mount the file read-only (for example at `/config/prices.json`) and set the variable to that path.

[`examples/prices.operator.example.json`](examples/prices.operator.example.json):

```json
{
  "version": "example-2026-11-29",
  "models": [
    {"provider": "openai", "model": "gpt-6.3-example",
     "input_usd_per_mtok": "3.00", "cached_input_usd_per_mtok": "0.15",
     "cache_write_30m_usd_per_mtok": "3.75", "cache_write_12h_usd_per_mtok": null,
     "output_usd_per_mtok": "15.00",
     "effective_from": null, "effective_until": "2027-01-01T00:00:00Z",
     "source_url": "https://developers.openai.com/api/docs/pricing", "checked_on": "2026-11-29"},
    {"provider": "openai", "model": "gpt-6.3-example",
     "input_usd_per_mtok": "2.50", "cached_input_usd_per_mtok": "0.125",
     "cache_write_30m_usd_per_mtok": "3.125", "cache_write_12h_usd_per_mtok": null,
     "output_usd_per_mtok": "12.50",
     "effective_from": "2027-01-01T00:00:00Z", "effective_until": null,
     "source_url": "https://developers.openai.com/api/docs/pricing", "checked_on": "2026-11-29"},
    {"provider": "google", "model": "gemini-3.5-flash",
     "input_usd_per_mtok": "1.20", "cached_input_usd_per_mtok": "0.12",
     "output_usd_per_mtok": "7.20", "effective_from": null, "effective_until": null,
     "source_url": "contract EX-2026-001, price schedule B", "checked_on": "2026-11-29"}
  ],
  "tier_models": {"openai/2h": ["gpt-6.3-example"]},
  "allowed_models": {"openai": ["gpt-6.2-astra", "gpt-6.2-sol", "gpt-6.3-example"]}
}
```

The model id and prices in the example are illustrative, not vendor facts.

Keys (only `version` is required):

- `version`: your own label, 1 to 64 characters. `/savings` shows it as `operator_price_version`.
- `models`: price entries with the fields of `prices.json` `models`. Required: `provider`, `model`, `input_usd_per_mtok`, `cached_input_usd_per_mtok`, `output_usd_per_mtok`, `effective_from`, `effective_until`, `source_url`, `checked_on`. Optional: `cache_write_30m_usd_per_mtok`, `cache_write_12h_usd_per_mtok`, `long_context_threshold`, `long_context_input_usd_per_mtok`, `long_context_cached_input_usd_per_mtok`, `long_context_output_usd_per_mtok`.
- `tier_models`: a tier key (`openai/2h`, `openai/8h`, `google/deferred`, or a `fake/*` tier with a model list) mapped to models that this tier accepts in addition to its built-in list. The tier's discount and token classes then apply to them. Tiers that accept any model of their provider (`openai/soonest`, `google/standard`) cannot be named. Add a model here only when the vendor documents it for that tier; the broker cannot check that.
- `allowed_models`: a provider mapped to a non-empty list of model ids. For a listed provider, `POST /jobs` accepts only those models: an explicit provider gets `422` naming the model, and `provider: auto` skips that candidate (the decision reason says so, and `422` when none is left). Providers that are not listed accept any model, as before.
- `tiers` is refused: tier discounts follow the vendor and come only from `prices.json`.

Override rule: when the file has any entry for a (provider, model), those entries replace every built-in entry for that model, all its dated periods included. All other built-in entries stay. The operator entries must cover every instant that the built-in entries of that model covered; otherwise startup is refused and the message names the model and the uncovered period, so restate the current price when you add a future one. This keeps a turn from becoming unpriced (and frozen that way in the savings ledger) by accident. Each price keeps its own `effective_from`, `effective_until`, `source_url` and `checked_on`, and is marked as coming from the operator.

Validation (also applied to the built-in `prices.json` at every startup):

- Valid UTF-8 JSON of at most 1 MiB, a regular file; no duplicate keys, no `NaN` or `Infinity`, no unknown keys at any level.
- `provider` is `openai`, `google` or `fake`; model ids are 1 to 128 characters from `A-Z a-z 0-9 . _ : / @ -`.
- Prices are decimal strings such as `"2.50"`: JSON numbers, exponents and signs are refused, at most 12 digits before and after the point, at least 0 and below 100000.
- `long_context_threshold` is `null` or a positive integer, and required when a long-context price is set.
- `effective_from` and `effective_until` are `null` or an ISO 8601 instant with a UTC offset or `Z` (`"2026-12-01T00:00:00Z"`); times without an offset and plain dates are refused, and `effective_from` must be before `effective_until`. The periods of one model must not overlap (from inclusive, until exclusive, `null` open-ended); a gap means "price unknown".
- `source_url` is 1 to 500 characters without control characters; a URL is recommended, a contract reference is allowed. `checked_on` is `YYYY-MM-DD`.
- `tier_models` and `allowed_models` lists are non-empty and hold no duplicates. To refuse every model of a provider, disable the provider.

Limits and additions apply when a job is accepted at `POST /jobs`. `POST /jobs/{id}/continue` keeps working for an existing job whose model is no longer allowed, and the job keeps the tier it was accepted on. The job view (`GET /jobs/{id}`) prices past turns with the table loaded now; `/savings` keeps the price of the day (see below).

## Savings method

Cost per turn comes from the vendor `usage` of that turn and the price entry (built-in or operator) in force at the time the broker saw the turn finish. When a turn finishes with usage, its tokens and costs are added to a savings ledger in the same SQLite transaction as the turn update: one row per UTC day, provider, tier and model, with exact Decimal sums. `/savings` reads only that ledger. Ledger rows are frozen: a later price table or operator price file does not change them, and a turn that was unpriced when it finished stays unpriced. On the first start of 1.2.0 the ledger is filled from the billed turns of an existing database, priced with the table loaded then. Entries carry `effective_from` (inclusive) and `effective_until` (exclusive), applied at 00:00 UTC. Savings are standard cost minus tier cost. All maths uses `Decimal`; rounding to six decimals happens only on output. The table is dated 2026-11-28 and holds only prices seen on the vendor pages that day.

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
- Google grounding with Google Search or Maps is billed per grounding query on the [pricing page](https://cloud.google.com/model-garden/pricing) (checked 29 Nov 2026), outside token usage. The broker does not count those fees.
- Fake models have their own prices, labelled as fake in the table.

These are list-price savings computed from vendor usage, not invoice figures. Contract discounts, credits, taxes and vendor billing rules (for example, Google does not bill a single-call turn that fails) are not applied, unless you put contract prices in an operator price file; the broker counts whatever usage the vendor reports.

## Retention

Off by default: without `BROKER_RETENTION_DAYS` nothing is ever deleted. With it set, a background task deletes finished jobs (`completed`, `failed`, `cancelled`, `incomplete`) whose last update is older than the retention period, oldest first within each of those states, together with their turns (instructions, metadata, `tools`, `vendor_options`, outputs, tool calls, usage) and webhook delivery records. It runs about 30 seconds after startup and then every `BROKER_PURGE_INTERVAL_SECONDS`, in batches of `BROKER_PURGE_BATCH` jobs, one transaction per batch on the event loop with a short pause between batches.

Kept, however old:

- jobs in `submitting`, `queued`, `in_progress`, `cancelling`, `requires_action` or `requires_continuation`;
- a finished job with a pending webhook delivery, until it is delivered or given up;
- a `completed` job with a follow-up turn in flight, and any job whose continue or cancel is running at that moment;
- the savings ledger, so `/savings` is the same before and after a purge.

After a purge, `GET /jobs/{id}` gives `404` and the job's `Idempotency-Key` can be used again: a retry with that key creates a new job. `PRAGMA secure_delete` is on, so deleted rows are overwritten in the database file, and after a run that deleted jobs the broker checkpoints and truncates the write-ahead log, so the deleted content is not left in the `-wal` file either. The database file does not shrink; SQLite reuses the freed pages. The idempotency window of a job therefore ends with its retention.

## States

Broker states: `submitting` (broker only), `queued`, `in_progress`, `requires_action`, `requires_continuation` (Google only), `completed`, `incomplete`, `failed`, `cancelling` (broker only) and `cancelled`. There is no `expired` state because neither vendor reports one. A turn past its target plus grace keeps being polled and is flagged `overdue: true`, also while its fetches fail.

`submitting` is written before the vendor create call and left once the vendor answers. A vendor create that has not answered after 150 seconds in total is abandoned with `502` (outcome unknown). One process owns the database, so at startup every job and turn still in `submitting`, whatever its age, lost its create to a process stop. The startup sweep marks it `failed` with `last_error` "submit outcome unknown; check the vendor console", because the vendor may or may not have started it. The sweep runs only at startup, because while the broker runs a submit in flight is in `submitting` too.

`/continue` does the same for the new turn: the turn is stored as `submitting` while the job keeps its state. A vendor refusal marks that turn `failed` and leaves the job continuable; the next `/continue` chains on the last turn the vendor accepted. A follow-up turn left in `submitting` by a process stop becomes `failed`, the job keeps its state, and `last_error` says the vendor may have started and billed a turn the broker does not track.

After the sweep, startup reconciliation looks for jobs still `queued`, `in_progress` or `cancelling` whose newest turn with a vendor id has already finished, which a stop between the turn write and the job write in an older version could leave. Each such job gets the state and error of that turn and its webhook is queued; a warning logs the number of jobs fixed. Each recorded poll outcome (turn, job state, webhook, next poll), and each group of writes on submit, continue and cancel, is one SQLite transaction, so a stop leaves all of it or none.

A failed fetch is counted per turn and shown at once in the job's `last_error` (sanitised), with the number of consecutive failures; the next successful fetch clears it. After `BROKER_POLL_MAX_NOT_FOUND` consecutive vendor `404` answers (for example a Google interaction past its 7-day retention) the turn and the job become `failed` with an error that says so, and the `job.failed` webhook fires. After `BROKER_POLL_MAX_FETCH_FAILURES` consecutive failed fetches of any kind (for example a revoked key), `404` answers included, the turn and the job become `failed` with the count and the last sanitised error, and `job.failed` fires; the vendor may still finish the turn. Each fetch has a total limit of `BROKER_POLL_FETCH_TIMEOUT_SECONDS` (90 seconds by default), and a fetch that hits it counts as a failure and backs off like any other.

Polling is scheduled per turn. Each turn keeps its own next poll time; the dispatcher starts one fetch per due turn, oldest due first, up to `BROKER_POLL_CONCURRENCY` at once, and never waits for a running fetch before it starts the next due turn, so one slow vendor answer delays only its own job. A turn is never fetched twice at once. The dispatcher looks again when a fetch finishes, on an inbound OpenAI event, at the earliest next poll time, and at least every `BROKER_POLL_SCAN_SECONDS`. On shutdown, fetches in flight are cancelled and those turns are polled again after the restart. A job whose provider is no longer configured on the broker is not polled; its `last_error` says so, and the broker checks again at the poll cap. Poll and webhook backoff are computed so that they cannot overflow, however many attempts a turn or delivery has.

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
             "overdue": false, "deadline_missed": false, "error": null,
             "metadata": {"ticket": "OPS-12"}}}
```

`metadata` is the job's own string map from submit. No links, and no output text unless `BROKER_WEBHOOK_INCLUDE_OUTPUT=true`. Headers follow [Standard Webhooks](https://github.com/standard-webhooks/standard-webhooks): `webhook-id`, `webhook-timestamp` and `webhook-signature: v1,<base64 HMAC-SHA256 of "{id}.{timestamp}.{body}">`. A `2xx` reply is success; redirects are not followed and count as a failure; the response body is not read. Each attempt, DNS lookup and connect included, must finish within `BROKER_WEBHOOK_TIMEOUT_SECONDS` in total. Up to `BROKER_WEBHOOK_CONCURRENCY` deliveries run at once and the dispatcher never waits for a running one, so a slow receiver holds one slot and delays no other job. Failed deliveries retry with exponential backoff and full jitter until `BROKER_WEBHOOK_MAX_ATTEMPTS` or `BROKER_WEBHOOK_MAX_AGE_SECONDS` is reached. A delivery that fails for any unexpected reason is counted and backed off the same way, with only the error type recorded, so it is never retried in a tight loop. Deduplicate on `webhook-id`.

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
- Tools and vendor options, OpenAI (checked 29 Nov 2026): `tools` go into the create body as written, in the Responses format (`{"type": "function", "name", "description", "parameters", "strict"}`), on every turn; the follow-up sample in the [function calling guide](https://developers.openai.com/api/docs/guides/function-calling) passes `tools` again with `previous_response_id`. `vendor_options` accepts `tool_choice`, `parallel_tool_calls`, `reasoning`, `text`, `temperature` and `top_p`, each a create body parameter in the [Responses create reference](https://developers.openai.com/api/docs/api-reference/responses/create).
- Tools and vendor options, Google (checked 29 Nov 2026 on the [Interactions API reference](https://docs.cloud.google.com/gemini-enterprise-agent-platform/reference/models/interactions-api)): `tools` go into the top-level `tools` field as written, in the Interactions format (`{"type": "function", "name", "description", "parameters"}`), on every turn, a resume included. `vendor_options` accepts top-level `response_format` and `generation_config`; inside `generation_config` only `temperature`, `top_p`, `seed`, `stop_sequences`, `thinking_level`, `thinking_summaries` and `tool_choice` (the reference lists `tool_choice` inside `GenerationConfig`). The broker merges it with its own `max_output_tokens`, and the broker's value wins.
- Any other `vendor_options` key gets `422` naming the allowed keys, so the broker's own fields (model, input, background, store, service tier, stream, window options, previous id, continuation token, instructions, `max_output_tokens`) cannot be overridden. The broker checks only these keys, not their values or the tool declarations; the vendor does, and a vendor `400` becomes `422`.
- Create calls are retried only when they cannot have reached the vendor (connect errors, pool timeouts) or the vendor answered `429`. A timeout or dropped connection after the request was sent is never retried, because a second create could start a second billed job; the API then returns `502` saying the outcome is unknown. Vendor `5xx` on create is not retried either. A vendor `429` that remains after the retries is returned as `429`. Each create has a total limit of 150 seconds, each fetch one of `BROKER_POLL_FETCH_TIMEOUT_SECONDS` (90 by default); httpx timeouts apply per read only. Reads are retried by the poller on its normal backoff; fetch errors show in the job's `last_error`, and repeated vendor `404` answers or `BROKER_POLL_MAX_FETCH_FAILURES` consecutive failures fail the turn (see [States](#states)).
- No streaming in v1.

## Limits

- OpenAI `2h` and `8h` completion windows are a public beta (changelog of 17 Nov 2026). Field names and behaviour may change.
- The Google adapter is tested against the documented samples only. No Google key was used and no live Google call was made.
- Savings are estimates from vendor usage and list prices, not invoices.
- No streaming, and the OpenAI replay path for an expired previous response is not implemented.
- A vendor `404` on a known id (for example a Google interaction past its 7-day retention) fails the turn and the job after `BROKER_POLL_MAX_NOT_FOUND` consecutive answers. Other fetch errors are polled at the capped backoff, show in `last_error`, and fail the turn and the job after `BROKER_POLL_MAX_FETCH_FAILURES` consecutive failures, although the vendor may still finish the turn.
- One process per database file (one uvicorn worker). SQLite and the per-job locks are process-local; the image starts uvicorn with `--workers 1`.
- `POST /jobs` and `POST /jobs/{id}/continue` store the new turn as `submitting` before the vendor call. A process stop during the call cannot be fully closed, because the vendor offers no idempotent create: the startup sweep then marks the turn `failed` and, for a follow-up, keeps the job's state and sets `last_error` to say the vendor may have started and billed a turn the broker does not track. A vendor timeout after the request was sent is reported the same way (`502`, outcome unknown).
- The built-in model lists and prices are compiled into the package (`tiers.py`, `prices.json`). An [operator price file](#operator-price-file) can add models and prices and limit models without a release, but not change tier discounts or target hours. Model limits apply when a job is accepted, not to `/continue` on an existing job.
- `/savings` counts whole UTC days for `since`, and its costs are frozen at the prices in force when each turn finished. Turns finished before an upgrade to 1.2.0 are priced with the table loaded at that first start.
- Without `BROKER_RETENTION_DAYS`, SQLite keeps job instructions, metadata, `tools`, `vendor_options`, model output, tool calls and webhook payloads in plain text until you remove the file. Job input, follow-up input and tool results are sent to the vendor but not stored. With retention on, copies made before a purge (backups, file system snapshots) still hold the deleted data, and each purge batch briefly holds the database, so a very large `BROKER_PURGE_BATCH` delays API requests (about 0.08 s for 500 jobs with 20 KB outputs in a local measurement).
- Polling concurrency is bounded: with every slot held by a slow vendor fetch, other due turns wait until a slot frees or a fetch reaches `BROKER_POLL_FETCH_TIMEOUT_SECONDS`.
- `/health` counts come from a snapshot up to 5 seconds old. Purge counts are not reported.
- OpenAI documents a minimum of 16 for `max_output_tokens`. The broker does not enforce it; the vendor `400` becomes `422`.
- `fake` jobs count in `/savings` under provider `fake`. The fake provider is enabled by default (`BROKER_FAKE_ENABLED=true`); set it to `false` to refuse new fake jobs.
- The Google Deferred model list follows the Deferred page (11 models, updated 24 Nov 2026); the 16 Nov release note names only nine.
- Unverified points. Each is isolated in one place in the code and marked `# Unverified:`:
  - OpenAI: which statuses can be cancelled. The broker forwards a cancel only for `queued` and `in_progress` and maps a vendor `4xx` to `409`.
  - OpenAI: whether the window discount applies to cached input and cache writes. The broker does not apply it there, which understates savings.
  - OpenAI: cache writes without a TTL breakdown are priced as 30 minute writes.
  - OpenAI `cached_tokens` (and cache writes) and Google `total_cached_tokens` are treated as subsets of input tokens.
  - Google: thinking tokens are priced at the output rate; tool-use tokens at the input rate, without discount. Checked again on 29 Nov 2026: the [Deferred page](https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/deferred-tier) (updated 24 Nov 2026) names input, output and thinking tokens as discounted and says nothing about tool-use tokens, and the [Agent Platform pricing page](https://cloud.google.com/model-garden/pricing) gives no tool-use token rate. If the discount does apply, the broker understates the savings.
  - Google: the `gemini-3.1-pro-preview` 200K threshold is compared with the turn's input tokens.
  - Google: the `continuation_token` is read from the top level of a `requires_continuation` interaction.
  - Google: the `standard` tier sends `background: true` without `service_tier`.
  - Google: the ADC scope `https://www.googleapis.com/auth/cloud-platform`.
  - Price change boundaries are applied at 00:00 UTC; the vendor pages give dates without a timezone.
- Verified on 29 Nov 2026 and no longer marked: OpenAI `instructions` and `max_output_tokens` are create body fields in the [Responses create reference](https://developers.openai.com/api/docs/api-reference/responses/create); the Google [Interactions API reference](https://docs.cloud.google.com/gemini-enterprise-agent-platform/reference/models/interactions-api) types `system_instruction` as a string and lists `max_output_tokens` inside `GenerationConfig`.

## Security notes

- API access needs the bearer token, compared in constant time. An ASGI middleware checks it from the headers before any body is read, and limits body size (`BROKER_MAX_BODY_BYTES`, 64 KiB for `/webhooks/openai`) by `Content-Length` and while reading, so an unauthenticated client cannot make the broker buffer a large body. Run the broker behind a TLS reverse proxy; `compose.yaml` binds to `127.0.0.1` only.
- Vendor keys, webhook secrets and the API token come from the environment only. They are never stored in SQLite, never returned, and redacted from logs: a filter rewrites every record (`Authorization`, `x-goog-api-key` and `api-key` values, bearer values, key shapes, and every configured secret). Vendor error messages pass through a sanitiser before they are stored or returned. A test runs a full job with sentinel secrets and checks logs, responses, the outbound webhook request and the database file.
- Outbound webhooks (SSRF): `https` only by default, no credentials in the URL, an optional port allowlist, and non-canonical IPv4 forms (`2130706433`, `0x7f.1`, `0177.0.0.1`, `127.1`) are refused. The host is resolved and every address must be public: private, loopback, link-local (including `169.254.169.254`), multicast, reserved, unspecified, CGNAT `100.64.0.0/10`, IPv6 ULA, the IPv4-mapped and IPv4-compatible forms of those, NAT64, 6to4 and Teredo are refused. The check runs at submit and again at every delivery, inside a custom network backend that connects to the vetted IP itself while TLS keeps the original hostname for SNI and certificate checks. That closes the DNS rebinding gap. httpx has no public hook for the network backend, so the broker sets it through httpx and httpcore internals; `pyproject.toml` bounds them to `httpx<0.30` and `httpcore<1.1`, and the broker refuses to start if the webhook connection pool would not use the vetting backend. The delivery client follows no redirects and ignores proxy environment variables. When a hostname resolves to a refused address, the error names the class (private, loopback, link-local and so on) but not the address, so the API cannot be used to map internal DNS names; a literal IP in the URL is echoed. `BROKER_WEBHOOK_ALLOW_PRIVATE=true` lifts the private and loopback block for local tests, but link-local targets stay refused in every mode, because that range holds the cloud instance metadata service (`169.254.169.254`): `169.254.0.0/16` and `fe80::/10`, link-local IPv4 inside IPv4-mapped, IPv4-compatible, IPv4-translated, NAT64 (`64:ff9b::/96`), 6to4 and Teredo addresses, the whole NAT64 local-use range `64:ff9b:1::/48`, and the metadata addresses outside link-local (`fd00:ec2::254` on AWS, `100.100.100.200` on Alibaba Cloud, `168.63.129.16` on Azure), at submit and at connect.
- Inbound OpenAI events are verified over the raw body with a constant-time compare and a 300 second window, and only trigger a re-fetch.
- The container runs as uid 10001 on a read-only root filesystem with all capabilities dropped; data lives in the `/data` volume.
- Pinned build inputs (read on 29 Nov 2026): the `Dockerfile` pins `python:3.12-slim` (Python 3.12.16 on Debian trixie) and the uv image (0.13.0) by digest, and CI pins `actions/checkout` (v7.0.1) and `astral-sh/setup-uv` (v10.4.0) by commit SHA. Update a tag and its digest or SHA together.
- Configuration errors never echo the rejected value, so a mistyped secret does not end up in startup logs. Operator price file errors name the place and the rule, never a price value.
- `/health` needs no token and therefore shows only counts, ages and a status, from a cached snapshot, so an unauthenticated caller can neither read job data nor make the broker run its count queries more often than every 5 seconds.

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
