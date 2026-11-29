# Configuration

The broker reads its configuration from environment variables only, in `src/deferred_broker/config.py` (`Settings`). Secrets are held as `SecretStr` and never written to the database or logs. An invalid value stops startup; the error names the variable but never echoes the rejected value. A blank value counts as unset for `OPENAI_API_KEY`, `OPENAI_WEBHOOK_SECRET`, `GOOGLE_PROJECT_ID`, `GOOGLE_ACCESS_TOKEN`, `BROKER_PRICE_FILE`, `BROKER_RETENTION_DAYS`, `BROKER_WEBHOOK_ENDPOINTS`, `BROKER_WEBHOOK_ALLOWED_PORTS` and `BROKER_TRUSTED_HOSTS`. [`.env.example`](../.env.example) lists every variable with a comment.

Booleans take the values pydantic accepts (`true`, `false`, `1`, `0`, `yes`, `no`, `on`, `off`, any case). Seconds and other decimal settings are decimal numbers; `inf`, `Infinity` and `nan` are refused. Every integer setting is at most 9223372036854775807 (the SQLite integer range); the tighter limits in the tables are unchanged.

## Core

| Variable | Default | Limit | Meaning |
|---|---|---|---|
| `BROKER_API_TOKEN` | required | at least 16 characters | Bearer token for every route except `/health` and `/webhooks/openai` (`openssl rand -hex 32`) |
| `BROKER_DB_PATH` | `broker.db` (`/data/broker.db` in the image) | not blank (a blank value stops startup; leave it unset for the default) | SQLite file. Must be empty or at schema version 10; see [Operations](operations.md#database-version) |
| `BROKER_LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`, any case | Logs are JSON lines on stdout with redaction, the `uvicorn` and `uvicorn.access` logs included |
| `BROKER_MAX_OUTPUT_TOKENS` | `4096` | at least 1 | Cap for `max_output_tokens` per turn; a larger request value gets `422`. A Google resume doubles the previous value up to this cap |
| `BROKER_MAX_BODY_BYTES` | `1048576` | at least 1024 | Largest API request body; larger bodies get `413`. It applies before the field limits, so raise it for inputs near the 1,000,000 character limit. `/webhooks/openai` has its own fixed 64 KiB limit |
| `BROKER_BODY_READ_TIMEOUT_SECONDS` | `30` | greater than 0, at most 600 | Total time a client may take to send a body; then `408`. Applies to the API and `/webhooks/openai` |
| `BROKER_TRUSTED_HOSTS` | unset (every Host) | comma-separated host names or `*.domain` patterns, lowercased, no scheme, port or path | Another `Host` gets `400` before auth, except `GET` and `HEAD /health`. The Host is compared without its port; IPv6 literal Host headers are not supported. Enforce the Host on the proxy too |
| `BROKER_VENDOR_MAX_RESPONSE_BYTES` | `16777216` (16 MiB) | 65536 to 268435456 | Largest vendor answer (create, fetch, cancel) read, counted after content decoding. After 5 oversized fetch answers in a row a turn is no longer polled until this is raised and the broker restarts; see [Vendor calls](architecture.md#vendor-calls) |
| `BROKER_PRICE_FILE` | unset | regular file, at most 1 MiB | Path of an [operator price file](#operator-price-file), read once at startup; any problem stops startup |

## Providers

| Variable | Default | Limit | Meaning |
|---|---|---|---|
| `BROKER_FAKE_ENABLED` | `true` | boolean | Enable the fake provider (no network, scripted by model name). Set `false` in production to refuse new fake jobs |
| `BROKER_FAKE_SPEED` | `60` | greater than 0 | Simulated seconds per wall second for fake jobs; also scales their poll delays |
| `OPENAI_API_KEY` | unset | | Enables the OpenAI provider |
| `OPENAI_WEBHOOK_SECRET` | unset | a `whsec_` value must be valid base64 and hold at least one byte | Enables `POST /webhooks/openai`. `whsec_<base64>` is decoded, any other value is used as raw bytes |
| `GOOGLE_PROJECT_ID` | unset | | Google project. The Google provider needs this plus a credential route |
| `GOOGLE_ACCESS_TOKEN` | unset | | Static OAuth access token (tests and short runs; it is not refreshed) |
| `BROKER_GOOGLE_ADC` | `false` | boolean | Use Application Default Credentials with refresh (needs the `google` extra, included in the image) |

## Poller

| Variable | Default | Limit | Meaning |
|---|---|---|---|
| `BROKER_POLL_SCAN_SECONDS` | `1` | greater than 0 | Longest time the dispatcher sleeps before it looks for due turns again |
| `BROKER_POLL_START_SECONDS` | `5` | greater than 0 | Base of the first poll delay: the first delay is max(this, window fraction below), then jittered to 50 to 100 percent of it |
| `BROKER_POLL_FACTOR` | `2` | at least 1 | Backoff factor per unchanged poll |
| `BROKER_POLL_CAP_SECONDS` | `900` | greater than 0 | Maximum poll delay (raised to the window-based start when that is larger) |
| `BROKER_POLL_WINDOW_FRACTION` | `0.01` | 0 to 1 | The first delay's base is at least this fraction of the window, 72 s for 2h, 288 s for 8h, 864 s for Google 24h; with the jitter the first poll comes at 50 to 100 percent of that (36 to 72 s for 2h) |
| `BROKER_POLL_CONCURRENCY` | `8` | 1 to 256 | Vendor fetches in flight at once, one per turn |
| `BROKER_POLL_MAX_NOT_FOUND` | `5` | at least 1 | Consecutive vendor `404` answers after which the turn and job become `failed`; a `404` to a cancel counts, any other answer ends the run, and an unsent fetch or a failed cancel changes nothing |
| `BROKER_POLL_MAX_FETCH_FAILURES` | `200` | at least 1 | Consecutive failed fetches, `404` included, after which the turn and job become `failed`; at the 900 s cap this is one to two days. A status that was read, or an oversized `2xx`, ends the run; a `2xx` that cannot be read or parsed (not JSON, a refused or corrupt coding, a broken body, nested deeper than 128 levels) counts as a failed fetch; fetches that were never sent and cancel calls are not counted |
| `BROKER_POLL_FETCH_TIMEOUT_SECONDS` | `90` | greater than 0, at most 3600 | Total time of one vendor fetch; a fetch that hits it counts as failed |
| `BROKER_OVERDUE_GRACE_SECONDS` | `1800` | at least 0 | A turn still running after its target plus this grace is flagged `overdue` |

## Retention

| Variable | Default | Limit | Meaning |
|---|---|---|---|
| `BROKER_RETENTION_DAYS` | unset (off) | greater than 0, fractions allowed, and at least `BROKER_WEBHOOK_MAX_AGE_SECONDS` / 86400 + 1 (2 days with the defaults) | Purge finished jobs whose last update is older than this; see [Retention](operations.md#retention) |
| `BROKER_PURGE_INTERVAL_SECONDS` | `3600` | at least 60 | Time between purge runs; the first run is about 30 s after startup |
| `BROKER_PURGE_BATCH` | `500` | 1 to 2000 | Jobs deleted per transaction; batches repeat until a short one |

## Webhooks

| Variable | Default | Limit | Meaning |
|---|---|---|---|
| `BROKER_WEBHOOK_ENDPOINTS` | unset (no webhooks) | JSON object, at most 64 endpoints, 1 to 4 `whsec_` keys of 24 to 64 bytes each, no key listed twice | Webhook receivers; required when a job sets `webhook_url`. See [Endpoint registry and keys](#endpoint-registry-and-keys) |
| `BROKER_WEBHOOK_SECRET` | must be unset | | Refused: startup fails when it is set (not blank), with a message that names `BROKER_WEBHOOK_ENDPOINTS` |
| `BROKER_WEBHOOK_INCLUDE_OUTPUT` | `false` | boolean | Add `output_text` to webhook payloads |
| `BROKER_WEBHOOK_ALLOW_HTTP` | `false` | boolean | Allow `http` webhook URLs (local tests only; warns at startup) |
| `BROKER_WEBHOOK_ALLOW_PRIVATE` | `false` | boolean | Allow private, loopback and other non-public targets (local tests only; warns at startup). Link-local and cloud metadata addresses stay refused |
| `BROKER_WEBHOOK_ALLOWED_PORTS` | unset (any port) | comma-separated ports 1 to 65535 | Optional port allowlist |
| `BROKER_WEBHOOK_CONCURRENCY` | `4` | at least 1 | Deliveries in flight at once |
| `BROKER_WEBHOOK_TIMEOUT_SECONDS` | `5` | greater than 0 | Total time of one delivery attempt, DNS lookup and connect included |
| `BROKER_WEBHOOK_MAX_ATTEMPTS` | `8` | at least 1 | Delivery attempts before giving up |
| `BROKER_WEBHOOK_MAX_AGE_SECONDS` | `86400` | greater than 0 | Give up on a delivery older than this; checked before each attempt, so an expired delivery is never signed or sent |
| `BROKER_WEBHOOK_BACKOFF_START_SECONDS` | `5` | greater than 0 | Base of the exponential retry backoff (full jitter) |
| `BROKER_WEBHOOK_BACKOFF_CAP_SECONDS` | `3600` | greater than 0 | Cap of the retry backoff |
| `BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS` | `5` | greater than 0, at most 60 | Total time of the submit-time DNS lookup of a webhook host, the wait for a slot included; past it the submit gets `503` with `Retry-After: 5` |
| `BROKER_WEBHOOK_DNS_CONCURRENCY` | `8` | 1 to 64 | Submit-time DNS lookups in flight; a lookup keeps its slot until it really ends |

## Outside the broker

These are not read by the broker process.

| Variable | Read by | Meaning |
|---|---|---|
| `BROKER_PORT` | `compose.yaml` | Host port mapped to the container port 8080 (default `8080`, bound to `127.0.0.1`) |
| `BROKER_URL` | `examples/submit_batch.py` | Broker base URL for the example (default `http://127.0.0.1:8080`; `--url` overrides it) |
| `BROKER_LIVE_OPENAI`, `BROKER_LIVE_GOOGLE`, `BROKER_LIVE_TIMEOUT_SECONDS` | `tests/live/` | Enable the live vendor tests and bound their wait; see [CONTRIBUTING](../CONTRIBUTING.md) |
| `BROKER_CHECK_BUILD_BACKEND` | `tests/unit/test_build_constraints.py` | Run the build backend pin check (CI) |

The image's uvicorn command (in the `Dockerfile`) sets `--workers 1`, `--limit-concurrency 256` and `--timeout-keep-alive 5`. These are not environment variables; override the command to change them, and see [Operations](operations.md#deploy).

Vendor calls use fixed timeouts in `src/deferred_broker/providers/http.py`, not settings: 10 s to get a free connection from the pool, 10 s to connect, 60 s per read or write, 150 s for a whole create (three attempts at most) and `BROKER_POLL_FETCH_TIMEOUT_SECONDS` for a whole fetch. A create whose three attempts all found no free connection ends as not sent within about 93 s.

## Endpoint registry and keys

Each receiver is registered with its own keys in `BROKER_WEBHOOK_ENDPOINTS`, as Standard Webhooks asks for one key per endpoint, so one receiver cannot forge deliveries that another accepts:

```sh
BROKER_WEBHOOK_ENDPOINTS='{"https://hooks.example.com/broker": "whsec_...",
                           "https://ops.example.net/hooks": ["whsec_new...", "whsec_old..."]}'
```

- The value is a JSON object (no duplicate keys) mapping a URL prefix to a key or a list of 1 to 4 keys. At most 64 endpoints. Each key is `whsec_` plus the base64 of 24 to 64 bytes (`echo "whsec_$(openssl rand -base64 32)"`), and a key may not appear twice anywhere, across endpoints or within one. Raw secrets are not accepted.
- A prefix is an absolute URL that passes the webhook URL rules (`https` unless `BROKER_WEBHOOK_ALLOW_HTTP=true`, no userinfo, a port in `BROKER_WEBHOOK_ALLOWED_PORTS` when set, no refused literal IP), with no query or fragment, no dot segments, no encoded slash or backslash in the path and no backslash. Each path byte has one accepted spelling: letters, digits and `- . _ ~ ! $ & ' ( ) * + , ; = : @` are written literally, and every other byte (brackets, space, `"`, `<`, `>`, a backtick, `^`, `{`, `|`, `}`, non-ASCII) is percent-encoded, with hex digits in either case. Also refused: `%2F`, `%5C`, a `%` without two hex digits, and `//`. A prefix that breaks this stops startup. Two prefixes that normalise to the same endpoint are refused. Any problem stops startup; the error quotes the prefix as scheme, host, port and path only, never a key.
- Matching: scheme, host (case-insensitive, trailing dot ignored) and effective port must be equal, and the path must start with the prefix path at a segment boundary: `/broker` covers `/broker` and `/broker/x`, not `/brokerx`. The longest prefix wins, and the query string is ignored. A `webhook_url` that matches no endpoint gets `422` at submit, before any DNS lookup.
- Each job records the registration its `webhook_url` matched at submit, shown as `webhook.endpoint` in job detail. Every delivery of the job is signed with that registration's keys as configured when the delivery is sent, so rotation works as below. Signing never moves to another registration: when the recorded prefix is removed from the registry, the job's deliveries fail with "the webhook endpoint this job was submitted under is no longer registered in BROKER_WEBHOOK_ENDPOINTS; not sent", nothing is signed or sent, and the delivery is not retried. A broader prefix that still covers the URL does not take over. A more specific prefix added later does not take over existing jobs either: when it covers a job's `webhook_url`, that job's pending and later deliveries fail permanently with "the webhook_url is now covered by another endpoint in BROKER_WEBHOOK_ENDPOINTS than the one this job was submitted under; not sent", are not signed with either key and are not sent. So delegating a path to its own receiver drops the queued events of existing jobs for that path. Respelling a prefix keeps the registration: host case, a default port and a trailing slash do not matter. A job without a recorded registration is never sent. The check is `webhooks.py` `WebhookQueue._signing_endpoint`.
- Rotation: every key listed for an endpoint signs each delivery, in the listed order. Add the new key next to the old one, restart, move the receiver to the new key, then remove the old key and restart again. During the overlap the receiver verifies with either key.
- `BROKER_WEBHOOK_SECRET`, one key shared by every receiver, is refused at startup: register each receiver with its own keys here.


## Operator price file

`BROKER_PRICE_FILE` points at a JSON file that adds or overrides model prices on top of the built-in `prices.json`, adds models to the tiers that have a fixed model list, and limits which models each provider accepts. The file is read and validated once at startup; the broker refuses to start on any problem and names it, for example `BROKER_PRICE_FILE: models[3].input_usd_per_mtok: must be a decimal string such as "2.50"`. Messages never repeat a price value. A startup log line `prices loaded` gives the versions and counts, without prices. In the container, mount the file read-only (for example at `/config/prices.json`) and set the variable to that path.

[`examples/prices.operator.example.json`](../examples/prices.operator.example.json):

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
- `models`: price entries with the fields of `prices.json` `models`. Required: `provider`, `model`, `input_usd_per_mtok`, `cached_input_usd_per_mtok`, `output_usd_per_mtok`, `effective_from`, `effective_until`, `source_url`, `checked_on`. Optional: `cache_write_30m_usd_per_mtok`, `cache_write_12h_usd_per_mtok`, `long_context_threshold`, `long_context_input_usd_per_mtok`, `long_context_cached_input_usd_per_mtok`, `long_context_output_usd_per_mtok`, `long_context_cache_write_30m_usd_per_mtok`, `long_context_cache_write_12h_usd_per_mtok`. A long-context rate of `"0"` is a zero price; only `null` or a missing key falls back to the base rate.
- `tier_models`: a tier key (`openai/2h`, `openai/8h`, `google/deferred`, or a `fake/*` tier with a model list) mapped to models that this tier accepts in addition to its built-in list. The tier's discount and token classes then apply to them. Tiers that accept any model of their provider (`openai/soonest`, `google/standard`) cannot be named. Add a model here only when the vendor documents it for that tier; the broker cannot check that.
- `allowed_models`: a provider mapped to a non-empty list of model ids. For a listed provider, `POST /jobs` accepts only those models: an explicit provider gets `422` naming the model, and `provider: auto` skips that candidate (the decision reason says so, and `422` when none is left). Providers that are not listed accept any model, as before.
- `tiers` is refused: tier discounts follow the vendor and come only from `prices.json`.

Override rule: when the file has any entry for a (provider, model), those entries replace every built-in entry for that model, all its dated periods included. All other built-in entries stay. The operator entries must cover every instant that the built-in entries of that model covered; otherwise startup is refused and the message names the model and the uncovered period, so restate the current price when you add a future one. This keeps a turn from becoming unpriced (and frozen that way in the savings ledger) by accident. Each price keeps its own `effective_from`, `effective_until`, `source_url` and `checked_on`, and is marked as coming from the operator.

Validation (also applied to the built-in `prices.json` at every startup):

- Valid UTF-8 JSON of at most 1 MiB, a regular file; no duplicate keys, no `NaN` or `Infinity`, no unknown keys at any level.
- `provider` is `openai`, `google` or `fake`; model ids are 1 to 128 characters from `A-Z a-z 0-9 . _ : / @ -`.
- Prices are decimal strings such as `"2.50"`: JSON numbers, exponents and signs are refused, at most 12 digits before and after the point, at least 0 and below 100000.
- `long_context_threshold` is `null` or a positive integer, and required when a long-context price is set. A turn whose total input tokens are above it (`>`) is priced at the long-context rates for all its token classes.
- `effective_from` and `effective_until` are `null` or an ISO 8601 instant with a UTC offset or `Z` (`"2026-12-01T00:00:00Z"`); times without an offset and plain dates are refused, and `effective_from` must be before `effective_until`. The periods of one model must not overlap (from inclusive, until exclusive, `null` open-ended); a gap means "price unknown".
- `source_url` is 1 to 500 characters without control characters; a URL is recommended, a contract reference is allowed. `checked_on` is `YYYY-MM-DD`.
- `tier_models` and `allowed_models` lists are non-empty and hold no duplicates. To refuse every model of a provider, disable the provider.

Limits and additions apply when a job is accepted at `POST /jobs`. `POST /jobs/{id}/continue` keeps working for an existing job whose model is no longer allowed, and the job keeps the tier it was accepted on. Job detail and the turn history show the charge the ledger froze when the turn finished (`cost_basis` `ledger`), as `/savings` does; only a running turn is priced with the table loaded now (`cost_basis` `estimate`, no savings). See [Tier choice and savings](savings.md#savings-method).
