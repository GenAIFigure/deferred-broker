# deferred-broker

A small HTTP service that sends LLM work to the discounted deferred tiers of OpenAI (Responses API background requests with a `2h` or `8h` completion window) and Google (Interactions API with `service_tier: "deferred"`), picks the cheapest tier that still meets your deadline, polls the vendor until the turn is done, and reports list-price savings from the usage the vendor returns.

Why: deferred tiers cost 30 to 50 percent less than standard processing, but each vendor has its own request fields, status names, follow-up rules and time targets. The broker hides that behind one job API with a fixed state machine, keeps all state in SQLite, and sends a signed webhook when a job needs you.

Version 1.3.0. OpenAI completion windows are a public beta; see [Limits](#limits). Upgrading from 1.2 changes the webhook configuration, the `/continue` body and the database schema (one-way); read the [CHANGELOG](CHANGELOG.md) first.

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
BROKER_API_TOKEN=$(openssl rand -hex 32) uv run uvicorn deferred_broker.app:create_app --factory --workers 1 --port 8080 --limit-concurrency 256
```

Run exactly one broker process (one uvicorn worker, one container) per database file. SQLite and the per-job locks that serialise continue, cancel and polling are process-local, so a second worker or replica would race on the same jobs.

The image starts uvicorn with `--limit-concurrency 256` and `--timeout-keep-alive 5`. At 256 open connections or requests in progress, uvicorn answers further requests with its own `503` without running the app; the connection is still accepted, so this is not a cap on accepted sockets. There is no environment variable for it: override the command to change it, and keep `--limit-concurrency` in your own uvicorn command (as in the command above) or set an equivalent limit on the proxy when you run without the image. Under sustained saturation the image healthcheck can get `503` too; with `--interval=30s --retries=3` Docker marks the container unhealthy after about 90 s. Compose `restart: unless-stopped` does not restart an unhealthy container; an orchestrator may.

## API

All bodies are JSON. Every route except `GET` and `HEAD /health` and `POST /webhooks/openai` needs `Authorization: Bearer $BROKER_API_TOKEN`. The token is checked from the headers before any body is read, so a request without it gets `401` whatever its body. Bodies above `BROKER_MAX_BODY_BYTES` (1 MiB by default; 64 KiB for `/webhooks/openai`) get `413`, from `Content-Length` before reading or as soon as a chunked body passes the limit. A body that is not complete within `BROKER_BODY_READ_TIMEOUT_SECONDS` (30 s by default) gets `408`. With `BROKER_TRUSTED_HOSTS` set, a request with another `Host` gets `400` before auth, except `GET` and `HEAD /health`. Trailing-slash redirects are off: `/jobs/` is `404`, not a redirect to `/jobs`. Timestamps are RFC 3339 in UTC. Money values are decimal strings in USD.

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
| `webhook_url` | Optional, `https` only, must match an endpoint registered in `BROKER_WEBHOOK_ENDPOINTS` (see [Webhooks](#webhooks)), checked against private networks (see [Security notes](#security-notes)). A URL with control characters, dot segments (also `%2e%2e`), an encoded slash or backslash (`%2F`, `%5C`) in the path or a backslash anywhere, or one that httpx cannot parse, gets `422` |
| `metadata` | Up to 16 string pairs |
| `tools` | Optional list of at most 128 tool declarations in the vendor's own format, sent on every turn. No credentials (see [Tool declarations](#tool-declarations)); at most 64 nesting levels per declaration and 262,144 bytes for all of them as compact JSON |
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

#### Tool declarations

Tool declarations are stored with the job and shown in job detail to every holder of the broker token, so a declaration that carries a credential is refused with `422` before anything is stored or sent. The message lists paths such as `tools[0].authorization` (at most five, then "and N more") and never a value. Field names are compared lowercased with everything but letters and digits removed, so `api_key`, `API-Key` and `apiKey` are one name. Refused:

- credential-named fields with a non-empty value: `authorization`, `auth`, `headers`, `key`, `token`, `api_key`, `access_token`, `secret`, `password`, `cookie`, `credentials`, `private_key` and similar, names ending in `token`, `secret`, `password`, `apikey`, `accesskey`, `subscriptionkey`, `credential(s)`, `privatekey` or `headers`, and names containing `authorization`, `apikey`, `secret`, `password`, `credential` or `bearer`;
- URLs with userinfo, or with a credential-named query or fragment parameter (the names above, `key`, `code`, `sig`, `signature`, `sas`, `jwt`, `X-Goog-Signature`, `X-Goog-Credential`, `X-Amz-Signature`, `X-Amz-Credential`, and any name ending in `signature`). URL-named fields (`*url`, `*uri`, `endpoint`) are always checked; any other string, list elements included, is checked when its whole value is an absolute URL;
- a whole value of the form `Bearer <token>`, under any key;
- any configuration string, under any field name and in prose too, that holds a well-known credential format: `sk-` API keys, Stripe, `whsec_`, GitHub, GitLab, Slack, AWS access key ids, Google API keys and OAuth tokens, Hugging Face, npm, PyPI, Shopify, SendGrid, and JWTs. A tool `description` that quotes an example key such as `AKIAIOSFODNN7EXAMPLE` is refused, because an example and a pasted live key have the same shape;
- a URL whose path segment, query value or fragment value holds such a format or a JWT, or an opaque run that looks like a random key: 32 or more characters from the base64, base64url and hex alphabets, with hyphenated UUIDs taken out, that holds 32 or more hex digits with both letters and digits, or mixes letters and digits (or both cases) with frequent class changes. Each segment and value is percent-decoded first (`+` stays `+`), so a standard base64 key sent with `%2F` and `%2B` is checked as one run.

Accepted inside URLs: hyphenated UUIDs, dates, version strings, kebab-case and snake_case slugs, CamelCase names (a run counts as a name when at least 70 percent of its letters and digits form words), and a whole path segment that is a lowercase SHA-1 or SHA-256 digest (40 or 64 hex digits, optionally `sha1:` or `sha256:`, or `sha512:` with 128), taken for a commit or content hash. Refused although they are not credentials, because the rule cannot tell them from a key: a 32-character hex id or MD5 without hyphens (use the hyphenated UUID form), an uppercase hex digest, a hex digest as a query or fragment value, an IPFS CID, and any base64 value. A `data:` URL (an image passed inline, for example the image generation tool's `input_image_mask.image_url`) is content, not an address: no URL rule applies to it, only the known formats.

Measured on seeded random samples, 4,000 per shape, each given as a percent-encoded query value and as a path segment: missed are 0.17 percent of standard base64 keys of 32 characters, 0.05 of 40, 0.03 of 44 and none of 64, 0.05 percent of 40-character AWS-style secret keys, 0.03 percent of base64url and of base62 keys, 0.6 and 0.9 percent of lowercase and uppercase base36 keys, and no hex key as a query value: 0.17 percent of all 44,000. As a whole path segment, lowercase hex keys of exactly 40 or 64 digits are accepted as digests (5.8 percent of hex keys of 32 to 64 digits). Wrongly refused are 0.07 to 0.25 percent of generated CamelCase names with digits, 0.23 to 0.25 percent of kebab-case and snake_case slugs with digits and versions, 0.5 percent of slugs around a CamelCase name, and no dotted names: 0.21 percent of all 32,000.

Exceptions: values under schema keys (`parameters`, `input_schema`, `output_schema`, `response_schema`, `json_schema`, `schema` and the like, in any spelling such as `parametersJsonSchema` or `inputSchema`) are not inspected, so a function parameter called `password` or `token` is fine; and `key` inside an attribute filter object (`type` `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in` or `nin` with a `value`) is an attribute name, not a credential. Job detail never returns such fields, also for jobs stored by earlier versions: credential fields are left out, and URL credentials, known formats and `Bearer` values show as `REDACTED`. There are no secret references, so tools that need credentials (for example an MCP server with auth) cannot be used through the broker. The check is by name and shape; see [Limits](#limits).

On the first start of 1.3, after schema migration 7, a startup sweep checks tool declarations stored by earlier versions with the precise rules only: credential-named fields, userinfo, credential-named parameters, known formats, JWTs and `Bearer` values. It never rewrites a row on the opaque-run rule alone, because that rule can be wrong and a rewrite is permanent. A row with credentials loses only the credential fields and URL parts; everything else stays as stored. A job whose declarations were rewritten cannot be continued (`409` "cannot continue this job: the broker rewrote its stored tool declarations ..."); submit a new job. Jobs whose tools held no credentials by those rules are not affected. Job detail applies the full rule set to what it shows, so it may show `REDACTED` in a legacy URL that only the opaque rule flags, while the stored declaration is kept and resent unchanged. A declaration stored by 1.2 deeper than 64 levels is kept when it holds no credentials, and the job can be continued; job detail shows it as `{"type": ..., "omitted": "..."}`, and it is stored and sent unchanged. A stored declaration that this Python cannot parse (about 10,000 levels) is dropped and the job cannot be continued.

Optional header `Idempotency-Key` (1 to 255 characters): the key is stored with the job and is unique. A repeat with the same key returns the existing job with `200` instead of submitting again, whatever its state (also `submitting`, or `failed` with an unknown outcome or a vendor `5xx`), with one exception. When the vendor refused the create with a definite `4xx` (so it started nothing), the key is released: the failed job stays on record without it, and a retry with the same key submits again. The body of a repeat is not compared with the first one; use a new key for a new request.

`202` returns the job with `tier`, `decision` (why this tier), `deadline`, `worst_case_finish` (now plus target hours times turns; `null` on a best-effort tier, see [Tier choice](#tier-choice)) and `estimated`. For the request above:

```json
{"standard_cost_usd": "0.032048", "tier_cost_usd": "0.019229", "savings_usd": "0.012819",
 "savings_pct": 40.0, "note": null,
 "token_estimate": {"input_tokens_per_turn": 6, "output_tokens_per_turn": 800, "turns": 1,
   "method": "input: characters / 4 (rough heuristic); output: max_output_tokens as an upper bound; one turn is priced, then multiplied by turns_expected; no cache or thinking tokens assumed"}}
```

`422` when the request is invalid or the requested tier does not meet the deadline (a best-effort tier stays a candidate for any deadline in the future, so this happens with an explicit tier); the message names the fastest option, for example `no tier meets the deadline (4.0h for 1 turn(s)); fastest option is openai/soonest, best effort without a vendor completion target`. A vendor that rejects the request gives `422` (vendor 400, 404, 422), `429` (vendor 429 after the create retries) or `502` (anything else) with the sanitised vendor message. A vendor create that has not answered within 150 seconds in total, an unexpected adapter error, and a `2xx` create answer the broker cannot use (no id, not JSON) all give `502` saying the outcome is unknown, because the vendor may have started the turn. The job is written in state `submitting` before the vendor call, so in each of these cases it stays stored as `failed` with the same message in `last_error`, and a job with a `webhook_url` gets a `job.failed` delivery, written in the same transaction. A create answer with a usable vendor id whose other fields cannot be read gives `202` instead: the job and turn are `queued`, the vendor id is kept and polled at once, the `Idempotency-Key` stays bound, and `last_error` reads "create answer for vendor id X could not be parsed (...); the vendor accepted the turn, its status is unknown; the broker keeps the vendor id and reads the status from the vendor" until the state changes.

Webhook URL checks at submit: without `BROKER_WEBHOOK_ENDPOINTS`, a `webhook_url` gets `422` naming that variable; a URL that matches no registered endpoint gets `422` "webhook_url rejected: it matches no endpoint in BROKER_WEBHOOK_ENDPOINTS" without a DNS lookup. The host is then resolved within `BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS`, with at most `BROKER_WEBHOOK_DNS_CONCURRENCY` lookups in flight; a lookup past the deadline, or no free lookup slot before it, gives `503` with `Retry-After: 5`, because the fault is on the broker's side, not in the URL. Retry later.

### Read a job: `GET /jobs/{id}`

```sh
curl -s localhost:8080/jobs/job_5f0c... -H "Authorization: Bearer $BROKER_API_TOKEN"
```

Returns state, `overdue`, `deadline_missed`, tier, `decision`, `recorded_decision` (the decision as stored at submit when the view rewords it, see [Tier choice](#tier-choice); `null` otherwise), estimate, metadata, `tools` (credential fields left out, see [Tool declarations](#tool-declarations)), `vendor_options`, `last_error` (sanitised), `turn_count`, `webhook` (`url`, `endpoint`, `deliveries` and `delivery_count`; `endpoint` is the registered prefix the job's deliveries are signed under, see [Webhooks](#endpoint-registry-and-keys)), and `turns[]`, each with `seq`, `vendor_id`, `state`, `vendor_status`, `vendor_tier` (the service tier the vendor says it used, as the vendor names it), `output_text`, `refusal` (an OpenAI refusal explanation, kept apart from the output), `tool_calls`, `usage`, `usage_basis`, `billing` (see [Savings method](#savings-method)), `cost` (`standard_cost_usd`, `tier_cost_usd`, `savings_usd`, `savings_pct`, or nulls with a `note` such as `"price unknown"` or `"token count unknown"`), `submitted_at` and `finished_at`. Vendor keys and vendor headers are never returned.

`turns` holds at most the latest 20 turns and `webhook.deliveries` at most the latest 20 deliveries, both oldest first, so the size of the answer does not grow with a job's history; `turns[-1]` is always the latest turn. `turn_count` and `webhook.delivery_count` give the totals, and `overdue` and `deadline_missed` cover all turns. Every response that returns the job view (submit, replay, cancel, continue) has the same shape. Page the rest:

- `GET /jobs/{id}/turns?after_seq=<0 to 2**63 - 1, default 0>&limit=<1 to 50, default 20>` returns `{"turns": [...], "next_after_seq": ...}`: turns with a `seq` above `after_seq`, oldest first, in the job detail's turn shape. Pass `next_after_seq` as `after_seq` for the next page; it is `null` on the last page.
- `GET /jobs/{id}/deliveries?cursor=<opaque>&limit=<1 to 50, default 20>` returns `{"deliveries": [...], "next_cursor": ...}`, oldest first, in the job detail's delivery shape. Pass `next_cursor` as `cursor`; it is `null` on the last page.

Both need the bearer token and give `404` for an unknown job and `422` for a bad parameter or cursor, an `after_seq` above 2**63 - 1 included, and a cursor whose time does not fit a finite float.

`overdue` is never set for a turn on a best-effort tier (OpenAI `soonest`, Google `standard`), because the vendor gives it no completion target. `deadline_missed` uses only the caller's deadline and is `false` for a job without one. For a job in a final state, `requires_action` or `requires_continuation`, it is `true` when the last turn the vendor accepted finished after the deadline (a follow-up the vendor refused, or one lost to a broker stop, does not count); a job that waits for you is judged by that turn, because the broker cannot speed you up. For any other job it is `true` once the deadline has passed.

### List jobs: `GET /jobs`

```sh
curl -s 'localhost:8080/jobs?state=queued,in_progress&provider=openai&limit=20' \
  -H "Authorization: Bearer $BROKER_API_TOKEN"
```

Jobs newest first, without turns and webhook deliveries. The list reads only the summary columns, never tools, vendor options, estimates or instructions. Filters, all optional:

| Parameter | Meaning |
|---|---|
| `state` | One or more broker states, as a repeated parameter or a comma list |
| `provider` | `openai`, `google` or `fake` |
| `created_after` | RFC 3339 with a timezone, inclusive |
| `created_before` | RFC 3339 with a timezone, exclusive |
| `limit` | Page size, default 50, at most 200 |
| `cursor` | The `next_cursor` of the previous page |

The answer is `{"jobs": [...], "next_cursor": ...}`. Each item has `id`, `provider`, `model`, `tier`, `state`, `overdue`, `deadline`, `deadline_missed`, `created_at`, `updated_at`, `metadata`, `last_error` and `turns` (the number of turns). `next_cursor` is opaque and `null` on the last page; pass it as `cursor` with the same filters for the next page. An unknown state, an invalid cursor (also one whose time does not fit a finite float) or an out-of-range limit gets `422`.

### Cancel: `POST /jobs/{id}/cancel`

```sh
curl -s -X POST localhost:8080/jobs/job_5f0c.../cancel -H "Authorization: Bearer $BROKER_API_TOKEN"
```

Forwarded to the vendor only while the job is `queued` or `in_progress`; `409` otherwise, and `409` with the vendor message when the vendor refuses. If the vendor accepts but has not finished, the job shows `cancelling` until the poller sees the outcome. A cancel can lose the race: the job then ends `completed`. A vendor cancel that has not answered after 30 seconds gives `502` and leaves the job as it was; the poller records the outcome if the vendor did cancel. While a cancel or continue holds a job, the poller does not wait for it: it polls that job again a few seconds later, so other jobs are not delayed.

### Continue: `POST /jobs/{id}/continue`

```sh
curl -s -X POST localhost:8080/jobs/job_5f0c.../continue \
  -H "Authorization: Bearer $BROKER_API_TOKEN" -H 'content-type: application/json' \
  -H 'Idempotency-Key: 6f1c2e1a-continue-1' \
  -d '{"after_turn": 1, "tool_results": [{"type": "function_call_output", "call_id": "call_abc123", "output": "{\"price\": 9.99}"}]}'
```

Starts a new turn on the same job, with the same provider, model, tier, `tools` and `vendor_options`, back to `queued`. Allowed from `requires_action` (tool results or new input), from `completed` (new `input`), and on Google from `requires_continuation` without `input` or `tool_results` (a resume). Send `input` or `tool_results`, not both. `409` from any other state.

`after_turn` is required: the `seq` of the job's latest turn as you last saw it, in any state (`turns[-1].seq` in the job view). Missing or below 1 gets `422`. When it is not the latest turn, because another continue came first or the last attempt failed, the answer is `409` "after_turn A is not the latest turn of this job: the latest is turn N (state) ...", and nothing is sent. Continue and cancel are serialised per job, so a second concurrent continue waits for the first and then gets `409`: one decision of the caller starts one vendor turn. While the latest turn is still `submitting` (the first turn while `POST /jobs` waits for the vendor, or a follow-up whose interrupted create could not be recorded), the answer is `409` "turn N is still submitting: the broker has no outcome for its vendor create yet, ... read the job again later", because the vendor may have accepted that create and a turn after it could bill twice.

`202` returns the current job view plus `continuation`: `{"seq": N, "state": "<turn state>", "turn": {...}}`, the turn this request reserved, in the job detail's turn shape. It is read by the turn's id, so it shows the request's own turn also after later turns, and once that turn is no longer among the latest 20 in job detail.

Optional header `Idempotency-Key` (1 to 255 characters, else `422`), unique per job: the same key on another job is independent, and keys on `/continue` are separate from those on `POST /jobs`. A repeat with the same key and an identical body (`after_turn` included) answers `200` with the current job view and the `continuation` of the turn that key reserved, and makes no vendor call, also while the first request is still running (it waits for it). When that turn is still `submitting`, the repeat gets the same `409` as above, ending "nothing was sent again". The same key with a different body or `after_turn` gets `422`. The same key whose turn ended failed before the vendor accepted it gets `409` with that turn's error and nothing is sent again: "which the vendor refused, so it started nothing" after a definite refusal, otherwise "which ended failed without a vendor id the broker could record; the vendor may have started and billed it". Keys on `/continue` are never released.

The new turn is stored as `submitting` before the vendor call, with the key, `after_turn` and a SHA-256 digest of the request (no request text), and the job keeps its state until the vendor accepts it. Vendor errors map to status codes as on submit. The turn is then stored as `failed` and stays the job's latest turn; the job keeps its state and its `updated_at` becomes the failure time. The turn's `error` and the job's `last_error` start with a note, followed by "; vendor answer: ...", and the HTTP error detail ends with the same note: "the vendor refused turn N, so it started nothing; to continue, send after_turn N", or "the outcome of turn N is unknown: the vendor may have started and billed it, but the broker does not track it; check the vendor console, and to continue anyway send after_turn N". To continue, send `after_turn N` (the failed turn); the vendor call still chains on the last turn the vendor accepted. A create answer with a usable vendor id whose other fields cannot be read is handled as on submit: `202`, turn `queued`, id kept and polled.

A request that ends while the vendor create is outstanding (the client went away, the server is stopping) records an unknown outcome before the cancellation completes. A follow-up turn is stored `failed` with "the outcome of turn N is unknown: ... to continue anyway send after_turn N; the request was cancelled before the vendor answered the create", the job keeps its state and its `last_error` gets the same text. On `POST /jobs` the job and its turn fail with "the request was cancelled before the vendor answered the create; outcome unknown, check the vendor console", `job.failed` is queued and the `Idempotency-Key` stays bound. A hard stop of the process is handled by the startup sweep (see [States](#states)).

A Google resume sends the vendor's continuation token and a `max_output_tokens` that must be higher than the tokens the previous turn generated, because the vendor asks for a value higher than the tokens generated so far. The broker counts output plus thinking tokens from the previous turn's usage. Without `max_output_tokens` it sends double the previous turn's value, capped at `BROKER_MAX_OUTPUT_TOKENS`, and refuses with `409` naming `BROKER_MAX_OUTPUT_TOKENS` only when that value is not higher than the generated count; a turn that used the cap but generated fewer tokens resumes at the cap. An explicit value at or below the count gets `422` "send at least N". When the vendor reported no token count for the previous turn, its `max_output_tokens` is the bound instead, and the messages say so. Submit with a `max_output_tokens` below the cap to leave room for resumes. Each turn shows the `max_output_tokens` it was sent with; a value above `BROKER_MAX_OUTPUT_TOKENS` gets `422`.

A job whose stored tool declarations the startup sweep rewrote or dropped gets `409` (see [Tool declarations](#tool-declarations)).

OpenAI follow-ups send `previous_response_id` and reuse exactly what the first turn sent: model, `service_tier: "default"`, background setting, window, and the `continuation_id` (`broker-<job id>`) only if the first turn had one (`turns_expected > 1`), as the vendor asks for queue priority. They send `instructions`, `tools` and `vendor_options` again, as the OpenAI function calling guide does with `previous_response_id`. Google follow-ups, a resume included, send `previous_interaction_id` with `service_tier: "deferred"`, `background: true` and `store: true`, and send `instructions`, `tools` and `vendor_options` again because Google does not carry turn-scoped fields over.

### Savings: `GET /savings?since=<RFC 3339>`

```sh
curl -s 'localhost:8080/savings?since=2026-11-01T00:00:00Z' -H "Authorization: Bearer $BROKER_API_TOKEN"
```

`totals` per provider and tier: `jobs`, `turns`, `unpriced_turns`, `tokens` (input, cached input, output, thinking, tool use), `standard_cost_usd`, `actual_cost_usd` and `savings_usd`, plus `price_table_date`, `operator_price_version` (`null` without an operator price file) and a note that the figures are list-price savings from vendor usage, not invoice figures. `totals` counts confirmed usage only, plus turns recorded before 1.3 (see [Savings method](#savings-method)). Turns kept out of it are listed in `unconfirmed`, per provider and tier: `unconfirmed_turns`, `unknown_amount_turns` (the unconfirmed turns whose amount is unknown: no token counts, or no price), `unbilled_turns`, `unconfirmed_standard_cost_usd` and `unconfirmed_tier_cost_usd` (priced at the broker tier; not savings). The unconfirmed money sums the known amounts only, so it is a lower bound when `unknown_amount_turns` is not zero.

The report is computed from the savings ledger (see [Savings method](#savings-method)), so it stays the same after a [retention purge](#retention). `since` counts whole UTC days: the day that contains `since` and every later day. `counted_from` gives the start of that day (`null` without `since`); `since` is echoed as given. A job counts in `jobs` on the UTC day of its first confirmed or legacy turn, so a `since` that splits a multi-day job counts its later turns but not the job. The ledger is read in one query in a worker thread, off the event loop.

### Health: `GET /health` and `HEAD /health`

No auth. Counts and ages only: never job ids, vendor ids, URLs, models, providers, tenant metadata or error text. `HEAD` gets the same status and headers as `GET`, without the body. Any other method gets `405` with `Allow: GET, HEAD`, and no request body is ever read. Both methods are exempt from `BROKER_TRUSTED_HOSTS`, so the image healthcheck on `127.0.0.1:8080` keeps working.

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
| `poller.overdue` | Active turns past their target plus `BROKER_OVERDUE_GRACE_SECONDS`; best-effort turns are never counted |
| `poller.oldest_overdue_seconds` | How long the most overdue turn has been overdue; `null` when none |
| `poller.webhook_queue` | Webhook deliveries still pending |

`503` when the database is unreachable, when a count query fails, or when the dispatcher has not completed a scan for longer than max(60 s, 10 x `BROKER_POLL_SCAN_SECONDS`), counted from startup before the first scan. The counts come from a snapshot at most 5 seconds old, so frequent calls never make the broker run the count queries more than once per 5 seconds; `in_flight` and `last_scan_age_seconds` are live. The counts are `null` when the database is unreachable or a count query fails; a failed count attempt is also kept for 5 seconds, so `/health` answers `503` without querying again during that time.

### API schema: `GET /openapi.json`

The OpenAPI schema of the routes, behind the bearer token like every other route. There is no docs UI.

### OpenAI webhook receiver: `POST /webhooks/openai`

Enabled only when `OPENAI_WEBHOOK_SECRET` is set (otherwise `404`). `POST` only: other methods get `405` with `Allow: POST` before any read. Point an OpenAI project webhook endpoint at `https://<your host>/webhooks/openai`. The broker verifies the signature over the raw body, then only schedules an immediate re-fetch of that response id through the adapter (`{"status": "scheduled"}`). It never takes state from the event payload and never waits for the job's lock. The re-fetch request is stored with the turn and stays open until a fetch that started after it is recorded (a failed fetch closes it too): a cancel or continue that holds the job and reschedules the turn does not push the fetch back, and after a restart the turn is polled first. Other event types and events for a turn that already finished return `200` with `{"status": "ignored"}`. An event for a response id that no turn has (yet) also returns `ignored`, but its `webhook-id` is not kept, so a repeat of the same delivery is handled again, for example once the create that returns the id has been recorded. A bad or stale signature, or a `webhook-timestamp` that is not 1 to 12 ASCII digits, returns `400`. Any other verified `webhook-id` is kept for 660 s (twice the 300 s tolerance plus 60 s), so a vendor retry or a replay of the same delivery returns `200` with `{"status": "duplicate"}` and schedules nothing. At most 10,000 ids are kept, oldest evicted first; ids longer than 128 characters are kept as their SHA-256.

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
| `BROKER_BODY_READ_TIMEOUT_SECONDS` | `30` | Total time a client may take to send a request body (greater than 0, at most 600); when it runs out the broker answers `408`. Applies to the API and `/webhooks/openai` |
| `BROKER_TRUSTED_HOSTS` | unset (every Host) | Comma-separated host names or `*.domain` patterns, lowercased, without scheme, port or path. When set, a request with another `Host` gets `400` before auth, except `GET` and `HEAD /health`. The `Host` is compared without its port, and IPv6 literal `Host` headers are not supported. Enforce the Host on the proxy in front as well |
| `BROKER_VENDOR_MAX_RESPONSE_BYTES` | `16777216` (16 MiB) | Largest vendor answer (create, fetch, cancel) the broker reads, counted after content decoding, 65536 to 268435456 (64 KiB to 256 MiB). After 5 oversized fetch answers in a row a turn is no longer polled until this is raised above the limit named in the job error and the broker restarts. See [Vendor calls](#vendor-calls) |
| `BROKER_PRICE_FILE` | unset | Path of an [operator price file](#operator-price-file), read once at startup. An invalid, missing or oversized file stops startup with the problem in the message |
| `BROKER_FAKE_ENABLED` | `true` | Enable the fake provider |
| `BROKER_FAKE_SPEED` | `60` | Fake simulated seconds per wall second; also scales poll delays for fake jobs |
| `OPENAI_API_KEY` | unset | Enables the OpenAI provider |
| `OPENAI_WEBHOOK_SECRET` | unset | Enables `POST /webhooks/openai`. `whsec_<base64>` is decoded, any other value is used as raw bytes. A `whsec_` value that is not valid base64 or holds no bytes stops startup with an error that names the variable, not the value |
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
| `BROKER_WEBHOOK_SECRET` | refused since 1.3.0 | Startup fails when it is set (not blank), with a message that names `BROKER_WEBHOOK_ENDPOINTS`. See the [CHANGELOG](CHANGELOG.md), Upgrading from 1.2 |
| `BROKER_WEBHOOK_ENDPOINTS` | unset (no webhooks) | Webhook receivers: a JSON object mapping a URL prefix to its own `whsec_` key or a list of 1 to 4 keys, at most 64 endpoints. Each job is bound to the prefix it matched at submit; removing a prefix fails the deliveries of its jobs. See [Webhooks](#webhooks) for the rules. Required when a job sets `webhook_url` |
| `BROKER_WEBHOOK_INCLUDE_OUTPUT` | `false` | Add `output_text` to webhook payloads |
| `BROKER_WEBHOOK_ALLOW_HTTP` | `false` | Allow `http` webhook URLs (local tests only, warns at startup) |
| `BROKER_WEBHOOK_ALLOW_PRIVATE` | `false` | Allow private, loopback and other non-public targets (local tests only, warns at startup). Link-local and cloud metadata addresses stay refused |
| `BROKER_WEBHOOK_ALLOWED_PORTS` | unset | Optional comma-separated port allowlist, ports 1 to 65535 |
| `BROKER_WEBHOOK_CONCURRENCY` | `4` | Deliveries in flight at once |
| `BROKER_WEBHOOK_TIMEOUT_SECONDS` | `5` | Total time limit for one delivery attempt, DNS lookup and connect included |
| `BROKER_WEBHOOK_MAX_ATTEMPTS` | `8` | Delivery attempts before giving up |
| `BROKER_WEBHOOK_MAX_AGE_SECONDS` | `86400` | Give up on a delivery older than this; checked before each attempt, so an expired delivery is never signed or sent |
| `BROKER_WEBHOOK_BACKOFF_START_SECONDS` | `5` | Base of the exponential retry backoff |
| `BROKER_WEBHOOK_BACKOFF_CAP_SECONDS` | `3600` | Cap of the retry backoff |
| `BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS` | `5` | Total time of the submit-time DNS lookup of a webhook host, the wait for a lookup slot included (greater than 0, at most 60). Past it, the submit gets `503` with `Retry-After: 5` |
| `BROKER_WEBHOOK_DNS_CONCURRENCY` | `8` | Submit-time DNS lookups in flight (1 to 64). A lookup keeps its slot until it really ends, also after the deadline |

`.env.example` lists every variable with a comment. An invalid value stops startup; the error names the variable but never echoes the rejected value.

## Tier choice

| Provider | Tier | Target per turn | Discount | Models |
|---|---|---|---|---|
| openai | `soonest` | none (best effort) | 0 | any |
| openai | `2h` | 2 h | 30 % | `gpt-6.2-astra`, `gpt-6.2-sol`, `gpt-6.1-terra`, `gpt-6-luna` |
| openai | `8h` | 8 h | 40 % | the same four |
| google | `standard` | none (best effort) | 0 | any |
| google | `deferred` | 24 h | 50 % | the 11 models on the Deferred page |
| fake | all five | mirrors the above | mirrors the above | `fake-*` |

Sources and the check date (2026-11-28) are in `src/deferred_broker/tiers.py` and `src/deferred_broker/prices.json`. An [operator price file](#operator-price-file) can add models to the `2h`, `8h` and `deferred` lists and limit which models each provider accepts.

Planning assumption: a job with `turns_expected` turns needs at most `target_hours * turns_expected` hours, because each turn starts after the previous one finished and each vendor target applies per request. Candidate tiers whose planned hours fit before the deadline compete on estimated cost; ties go to the shorter target. With `provider: auto` the candidates come from every enabled provider in the model map. The decision and its reason are stored on the job.

OpenAI `soonest` and Google `standard` have no vendor completion target, so they are best effort: they stay candidates for any deadline, but choosing one is reported as such in `decision` ("best effort: openai/soonest has no vendor completion target, so the job has no finish bound"), the job's `worst_case_finish` is `null` (also for jobs from 1.2), their turns are never flagged `overdue`, and the "no tier meets the deadline" message names a best-effort fastest option as best effort. Job detail never says "plans 0h" for such a job: a decision stored by 1.2 is shown in the 1.3 wording and an explicit best-effort choice gets the best-effort note, with the stored text in `recorded_decision`. Stored rows are not changed.

The estimate uses `characters / 4` for input tokens and `max_output_tokens` as the output upper bound. One turn is priced and the cost multiplied by `turns_expected`, so per-turn rules such as the long-context rates apply per turn. It is a planning number, not a forecast.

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

Limits and additions apply when a job is accepted at `POST /jobs`. `POST /jobs/{id}/continue` keeps working for an existing job whose model is no longer allowed, and the job keeps the tier it was accepted on. The job view (`GET /jobs/{id}`) prices past turns with the table loaded now; `/savings` keeps the price of the day (see below).

## Savings method

Cost per turn comes from the vendor `usage` of that turn and the price entry (built-in or operator) in force at the time the broker saw the turn finish. Every finished turn is added to a savings ledger exactly once, whatever the provider or the path that ended it, in the same SQLite transaction as the turn update (a turn the startup sweep fails is ledgered in the sweep's transaction): one row per UTC day, provider, tier and model, with exact Decimal sums. `/savings` reads only that ledger. Ledger rows are frozen: a later price table or operator price file does not change them, and a turn that was unpriced when it finished stays unpriced. On the first start of 1.2.0 the ledger is filled from the billed turns of an existing database, priced with the table loaded then. Entries carry `effective_from` (inclusive) and `effective_until` (exclusive), applied at 00:00 UTC. Savings are standard cost minus tier cost. All maths uses `Decimal`; rounding to six decimals happens only on output. The table version (`price_table_date` in `/savings`) is 2026-11-28 and it holds only prices seen on the vendor pages (the fake rows are not vendor prices): the Google entries were checked on 2026-11-28, the four OpenAI window model entries (`gpt-6.2-astra`, `gpt-6.2-sol`, `gpt-6.1-terra`, `gpt-6-luna`) again on 2026-11-29, when their long-context and 12 h cache-write rates were added.

Each finished turn gets one `billing` class, shown with its `cost` on the turn in job detail and used by the ledger; the views and the ledger use the same classification. `usage_basis` says where the turn's usage came from: `final` (a terminal vendor response that the vendor bills), `interim` (a nonterminal response: the turn ended without a final one, for example after a local polling failure), `partial` (some billed work before a failure, amount unknown), `unbilled` (an outcome the vendor documents as not billed), `undocumented` (an OpenAI failed or cancelled response with usage, whose billing the vendor does not document), `uncounted` (no complete token counts: a terminal response without a usage object or without the input or output count, a create whose outcome is unknown, an interrupted create, a create lost to a stop, polling given up without usage), or `null` for a turn finished before 1.3.

| `billing` | When | Counted in `/savings` |
|---|---|---|
| `confirmed` | `usage_basis` `final` and the response names the vendor tier the broker tier is priced at: OpenAI `default` for `soonest`, `2h` and `8h`, Google `deferred` for `deferred`. On a tier without a discount (OpenAI `soonest`, Google `standard`) a response that names no tier is confirmed too. Google documents no value for Standard, so on `standard` any named tier is unconfirmed | `totals` |
| `unconfirmed` | `usage_basis` `interim`, `partial`, `undocumented` or `uncounted`; or a response that names another vendor tier, on every tier, `soonest` and `standard` included; or a discounted tier whose response names no tier. Such a turn is not repriced at the tier the vendor names: the table has no rates for it. A turn without token counts has cost `null` with note "token count unknown" | `unconfirmed`, money priced at the broker tier, not savings; a turn of unknown amount also in `unknown_amount_turns` |
| `unbilled` | An outcome the vendor documents as not billed (`usage_basis` `unbilled`): a create the vendor refused with a definite `4xx` (it started nothing), on `POST /jobs` or `/continue`, and a Google failed interaction without model output or function call steps. `cost` is `0.000000` for standard, tier and savings, `savings_pct` `null`, note "not billed: the vendor documents this outcome as not billed" | `unconfirmed.unbilled_turns`, no money |
| `legacy` | Turns finished before 1.3, without provenance (`usage_basis` `null`). A legacy turn without usage has cost `null` with note "not counted: finished before version 1.3 without token counts, as 1.2 left it" | `totals`, as 1.2 counted them; without usage not counted, as in 1.2 |

`billing` is `null` while a turn is unfinished. A failed Google interaction with model output or function call steps but without a usage object is one unconfirmed turn without money. Ledger rows written by 1.2 keep their values; migration 6 only adds columns, and the startup backfill marks pre-1.3 turns without usage as ledgered without counting them. A 1.2 turn that was still running at the upgrade and finishes under 1.3 follows the 1.3 rules. A job counts in `jobs` once, on the day of its first confirmed or legacy turn.

| Token class | OpenAI | Google |
|---|---|---|
| Input (minus cached and cache writes) | input rate, discounted | input rate, discounted |
| Cached input | cached rate, not discounted | cached rate, discounted ("on top of the cached rate") |
| Cache writes (30 min, 12 h) | write rate, not discounted | not reported in usage |
| Output | output rate, discounted (reasoning tokens are part of output tokens) | output rate, discounted |
| Thinking | n/a | output rate, discounted |
| Tool use | n/a | input rate, not discounted |

Notes:

- When a model or a needed rate is missing, cost and savings are `null` with `price unknown`. No number is made up.
- `gpt-6.2-astra`, `gpt-6.2-sol`, `gpt-6.1-terra` and `gpt-6-luna` use their long-context rates when a turn's input tokens exceed 272,000: input, cached input, cache writes and output, for the whole request, as the OpenAI model pages say for "more than 272K input tokens" (checked 29 Nov 2026). The window discount is applied on top of the long-context rates. That is an Unverified reading: the OpenAI pricing page states window rates as 30 and 40 percent below Standard and does not exclude long-context requests, but it does not say so explicitly either.
- `gemini-3.1-pro-preview` uses its higher rates when a turn's input tokens exceed 200,000.
- `gemini-3.1-flash-lite` is priced at its text rate; its audio input rate is not modelled.
- Price changes on 1 Dec 2026 (`gemini-4-carbon`, `gemini-4-argon`) and 1 Jan 2027 (`gemini-3.8-flash`, `gemini-3.7-flash`, `gemini-3.6-flash`) are separate table entries.
- Google's "50% credits back on net spend" promotion is a credit, not a list price, and is ignored.
- Google grounding with Google Search or Maps is billed per grounding query on the [pricing page](https://cloud.google.com/model-garden/pricing) (checked 29 Nov 2026), outside token usage. The broker does not count those fees.
- Fake models have their own prices, labelled as fake in the table.

These are list-price savings computed from vendor usage, not invoice figures. Contract discounts, credits and taxes are not applied, unless you put contract prices in an operator price file. Of the vendor billing rules, only the documented unbilled outcomes are modelled (`unbilled` above); OpenAI failed or cancelled responses with usage are kept apart as unconfirmed (`undocumented`), because the vendor does not document whether they are billed.

## Retention

Off by default: without `BROKER_RETENTION_DAYS` nothing is ever deleted. With it set, a background task deletes finished jobs (`completed`, `failed`, `cancelled`, `incomplete`) whose last update is older than the retention period, oldest first within each of those states, together with their turns (instructions, metadata, `tools`, `vendor_options`, outputs, tool calls, usage) and webhook delivery records. It runs about 30 seconds after startup and then every `BROKER_PURGE_INTERVAL_SECONDS`, in batches of `BROKER_PURGE_BATCH` jobs, one transaction per batch on the event loop with a short pause between batches.

Kept, however old:

- jobs in `submitting`, `queued`, `in_progress`, `cancelling`, `requires_action` or `requires_continuation`;
- a finished job with a pending webhook delivery, until it is delivered or given up;
- a `completed` job with a follow-up turn in flight, and any job whose continue or cancel is running at that moment;
- the savings ledger, so `/savings` is the same before and after a purge.

After a purge, `GET /jobs/{id}` gives `404` and the job's `Idempotency-Key` can be used again: a retry with that key creates a new job. `PRAGMA secure_delete` is on, so deleted rows are overwritten in the database file. Each delete batch also records a pending checkpoint in the database, in the same transaction, and every sweep while one is pending, also a sweep that deletes nothing, runs `wal_checkpoint(TRUNCATE)`, so the deleted content is not left in the `-wal` file either. The checkpoint never waits for another connection: when one blocks it (a reader holding a snapshot, a backup, the `sqlite3` shell), the broker logs the warning "retention checkpoint blocked by another database connection; purged content may remain in the database files until a later sweep". Independent of retention, the broker also tries a pending checkpoint at every start and every 30 s while it runs, whether or not `BROKER_RETENTION_DAYS` is set, until `wal_checkpoint(TRUNCATE)` succeeds; this covers a purge and the startup sweep of stored tool credentials. A blocked attempt logs the warning "pending checkpoint blocked by another database connection; purged or redacted content may remain in the database files until a later attempt", and success logs "pending checkpoint done". Erased content therefore leaves the files within about 30 s after the blocking connection ends. The database file does not shrink; SQLite reuses the freed pages. The idempotency window of a job therefore ends with its retention.

## Backup

SQLite runs in WAL mode, so a plain copy of the main database file can miss committed rows that are still in the `-wal` file. Take a backup in one of two ways:

- Stop the broker and copy the database file together with its `-wal` and `-shm` files if present.
- Take an online backup with SQLite's backup API, for example inside the container (adjust the path to `BROKER_DB_PATH`):

  ```sh
  docker compose exec broker python -c "import sqlite3; s = sqlite3.connect('/data/broker.db'); d = sqlite3.connect('/data/broker-backup.db'); s.backup(d); d.close(); s.close()"
  ```

Before you rely on the copy, check it with `PRAGMA integrity_check` and check that its latest job and turn match the live database. A backup holds whatever the database held at that moment, also content that a later purge or the tool credential sweep erases from the live files. An open backup connection can block the pending checkpoint for as long as it runs (see [Retention](#retention)).

## States

Broker states: `submitting` (broker only), `queued`, `in_progress`, `requires_action`, `requires_continuation` (Google only), `completed`, `incomplete`, `failed`, `cancelling` (broker only) and `cancelled`. There is no `expired` state because neither vendor reports one. A turn past its target plus grace keeps being polled and is flagged `overdue: true`, also while its fetches fail. Turns on best-effort tiers have no target and are never flagged; a 1.2 overdue flag on such a running turn is cleared on its next poll.

`submitting` is written before the vendor create call and left once the vendor answers. A vendor create that has not answered after 150 seconds in total is abandoned with `502` (outcome unknown). One process owns the database, so at startup every job and turn still in `submitting`, whatever its age, lost its create to a process stop. The startup sweep marks it `failed` with `last_error` "submit outcome unknown; check the vendor console", because the vendor may or may not have started it, and queues `job.failed` for a job with a `webhook_url` in the same transaction, so a second restart does not queue it again. Each turn it fails is ledgered in the same transaction as an unconfirmed turn of unknown amount (`usage_basis` `uncounted`), because the vendor may have billed it. The sweep runs only at startup, because while the broker runs a submit in flight is in `submitting` too.

`/continue` does the same for the new turn: the turn is stored as `submitting` while the job keeps its state. A vendor refusal marks that turn `failed` and leaves the job continuable; the failed turn is the job's latest turn, so the next `/continue` sends `after_turn` with its `seq` and chains on the last turn the vendor accepted. A follow-up turn left in `submitting` by a process stop becomes `failed`, the job keeps its state, and `last_error` says the vendor may have started and billed a turn the broker does not track, and to continue with `after_turn` set to the `seq` of that failed turn.

After the sweep, startup reconciliation looks for jobs still `queued`, `in_progress` or `cancelling` whose newest turn with a vendor id has already finished, which a stop between the turn write and the job write in an older version could leave. Each such job gets the state and error of that turn and its webhook is queued; a warning logs the number of jobs fixed. Each recorded poll outcome (turn, job state, webhook, next poll), and each group of writes on submit, continue and cancel, is one SQLite transaction, so a stop leaves all of it or none.

A failed fetch is counted per turn and shown at once in the job's `last_error` (sanitised), with the number of consecutive failures; the next successful fetch clears it. After `BROKER_POLL_MAX_NOT_FOUND` consecutive vendor `404` answers (for example a Google interaction past its 7-day retention) the turn and the job become `failed` with an error that says so, and the `job.failed` webhook fires. After `BROKER_POLL_MAX_FETCH_FAILURES` consecutive failed fetches of any kind (for example a revoked key), `404` answers included, the turn and the job become `failed` with the count and the last sanitised error, and `job.failed` fires; the vendor may still finish the turn. A fetch answer larger than `BROKER_VENDOR_MAX_RESPONSE_BYTES` is not counted as a failure; after 5 such answers in a row the turn is no longer polled until the limit is raised (see [Vendor calls](#vendor-calls)). A local polling failure on a turn that holds usage from an earlier response marks that usage `interim`, so it is not confirmed. Each fetch has a total limit of `BROKER_POLL_FETCH_TIMEOUT_SECONDS` (90 seconds by default), and a fetch that hits it counts as a failure and backs off like any other.

Polling is scheduled per turn. Each turn keeps its own next poll time; the dispatcher starts one fetch per due turn, oldest due first, up to `BROKER_POLL_CONCURRENCY` at once, and never waits for a running fetch before it starts the next due turn, so one slow vendor answer delays only its own job. A turn is never fetched twice at once. The dispatcher looks again when a fetch finishes, on an inbound OpenAI event, at the earliest next poll time, and at least every `BROKER_POLL_SCAN_SECONDS`. On shutdown, fetches in flight are cancelled and those turns are polled again after the restart; a turn with an open inbound poll request is polled at once after the restart. A job whose provider is no longer configured on the broker is not polled; its `last_error` says so, and the broker checks again at the poll cap. Poll and webhook backoff are computed so that they cannot overflow, however many attempts a turn or delivery has.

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

On every final state and on `requires_action` and `requires_continuation`, the broker queues a delivery in SQLite and posts the event below. That includes `job.failed` for a job whose initial create failed (a vendor `4xx`, a `429` after the retries, an unknown outcome) and for a job the startup sweep fails, written in the same transaction as the failure and never twice.

```json
{"type": "job.completed", "job_id": "job_5f0c...", "state": "completed",
 "created_at": "2026-11-28T10:00:00Z",
 "summary": {"provider": "openai", "model": "gpt-6.2-astra", "tier": "8h", "turns": 1,
             "overdue": false, "deadline_missed": false, "error": null,
             "metadata": {"ticket": "OPS-12"}}}
```

`metadata` is the job's own string map from submit. No links, and no output text unless `BROKER_WEBHOOK_INCLUDE_OUTPUT=true`. Headers follow [Standard Webhooks](https://github.com/standard-webhooks/standard-webhooks): `webhook-id`, `webhook-timestamp` and `webhook-signature: v1,<base64 HMAC-SHA256 of "{id}.{timestamp}.{body}">`, one space-separated `v1,` value per key of the receiver's endpoint (see below). A `2xx` reply is success; redirects are not followed and count as a failure; the response body is not read; cookies are never stored or sent. Each attempt, DNS lookup and connect included, must finish within `BROKER_WEBHOOK_TIMEOUT_SECONDS` in total. Up to `BROKER_WEBHOOK_CONCURRENCY` deliveries run at once and the dispatcher never waits for a running one, so a slow receiver holds one slot and delays no other job. Failed deliveries retry with exponential backoff and full jitter until `BROKER_WEBHOOK_MAX_ATTEMPTS` or `BROKER_WEBHOOK_MAX_AGE_SECONDS` is reached. The age is checked before each attempt: a delivery older than `BROKER_WEBHOOK_MAX_AGE_SECONDS`, also after downtime, is failed with "not sent" before it is signed or a connection is opened, and its attempts are not counted. A delivery that fails for any unexpected reason is counted and backed off the same way, with only the error type recorded, so it is never retried in a tight loop. Deduplicate on `webhook-id`.

### Endpoint registry and keys

Each receiver is registered with its own keys in `BROKER_WEBHOOK_ENDPOINTS`, as Standard Webhooks asks for one key per endpoint, so one receiver cannot forge deliveries that another accepts:

```sh
BROKER_WEBHOOK_ENDPOINTS='{"https://hooks.example.com/broker": "whsec_...",
                           "https://ops.example.net/hooks": ["whsec_new...", "whsec_old..."]}'
```

- The value is a JSON object (no duplicate keys) mapping a URL prefix to a key or a list of 1 to 4 keys. At most 64 endpoints. Each key is `whsec_` plus the base64 of 24 to 64 bytes (`echo "whsec_$(openssl rand -base64 32)"`), and a key may not appear twice anywhere, across endpoints or within one. Raw secrets are not accepted.
- A prefix is an absolute URL that passes the webhook URL rules (`https` unless `BROKER_WEBHOOK_ALLOW_HTTP=true`, no userinfo, a port in `BROKER_WEBHOOK_ALLOWED_PORTS` when set, no refused literal IP), with no query or fragment, no dot segments, no encoded slash or backslash in the path and no backslash. Two prefixes that normalise to the same endpoint are refused. Any problem stops startup; the error quotes the prefix as scheme, host, port and path only, never a key.
- Matching: scheme, host (case-insensitive, trailing dot ignored) and effective port must be equal, and the path must start with the prefix path at a segment boundary: `/broker` covers `/broker` and `/broker/x`, not `/brokerx`. The longest prefix wins, and the query string is ignored. A `webhook_url` that matches no endpoint gets `422` at submit, before any DNS lookup.
- Each job records the registration its `webhook_url` matched at submit, shown as `webhook.endpoint` in job detail. Every delivery of the job is signed with that registration's keys as configured when the delivery is sent, so rotation works as below. Signing never moves to another registration: when the recorded prefix is removed from the registry, the job's deliveries fail with "the webhook endpoint this job was submitted under is no longer registered in BROKER_WEBHOOK_ENDPOINTS; not sent", nothing is signed or sent, and the delivery is not retried. A broader prefix that still covers the URL does not take over, and a more specific prefix added later does not take over existing jobs. Respelling a prefix keeps the registration: host case, a default port and a trailing slash do not matter.
- Jobs stored before 1.3 carry no registration. At the first 1.3 start with `BROKER_WEBHOOK_ENDPOINTS` set, each is bound once to the prefix that covers its URL in the registry of that start; see the [CHANGELOG](CHANGELOG.md), Upgrading from 1.2, before you change the registry in the same restart. A job whose URL no prefix covers stays unbound: each delivery attempted while no prefix covers it is given up for good with "webhook_url matches no endpoint in BROKER_WEBHOOK_ENDPOINTS; not sent" and is not retried. Once a covering prefix is registered, the job is bound to it at the next start or delivery and later deliveries are sent.
- Rotation: every key listed for an endpoint signs each delivery, in the listed order. Add the new key next to the old one, restart, move the receiver to the new key, then remove the old key and restart again. During the overlap the receiver verifies with either key.
- `BROKER_WEBHOOK_SECRET` (one key for every receiver, up to 1.2) is refused at startup. To move an old secret over, see the [CHANGELOG](CHANGELOG.md), Upgrading from 1.2.

Each receiver verifies with its own endpoint key. The snippet accepts a header with several space-separated signatures, so during a rotation it verifies with either key.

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

The snippet also takes a raw (non-`whsec_`) secret as UTF-8 bytes, as `OPENAI_WEBHOOK_SECRET` does, so a receiver that held a raw 1.2 secret keeps working after that secret is registered as `whsec_` plus its base64. The same scheme verifies inbound OpenAI events. The secret handling (`whsec_` prefix, then base64) and the 300 second tolerance in both directions come from the OpenAI Python SDK (`src/openai/lib/_webhooks.py`) and the Standard Webhooks spec that the OpenAI webhook guide points to; the OpenAI docs text itself does not state them.

## Vendor calls

- OpenAI: `POST /v1/responses` with `background: true`, `store: true` (follow-ups and retrieval need the stored response), `service_tier: "default"` (windows require Standard processing), no `stream`, and for `2h` and `8h` also `background_options: {completion_window, continuation_id}`. The `continuation_id` is set on the first turn only when `turns_expected > 1`; follow-ups send it exactly when the first turn did. `2h` and `8h` are rejected with `422` for models outside the four beta models; `soonest` works with any model. Stored responses fall under OpenAI's application state retention (30 days by default).
- Google: `POST https://aiplatform.googleapis.com/v1/projects/{project}/locations/global/interactions` with `service_tier: "deferred"`, `background: true` and `store: true`. Only the global endpoint supports Deferred. Auth is an OAuth bearer token, static or through ADC with refresh.
- Tools and vendor options, OpenAI (checked 29 Nov 2026): `tools` go into the create body as written, in the Responses format (`{"type": "function", "name", "description", "parameters", "strict"}`), on every turn; the follow-up sample in the [function calling guide](https://developers.openai.com/api/docs/guides/function-calling) passes `tools` again with `previous_response_id`. `vendor_options` accepts `tool_choice`, `parallel_tool_calls`, `reasoning`, `text`, `temperature` and `top_p`, each a create body parameter in the [Responses create reference](https://developers.openai.com/api/docs/api-reference/responses/create).
- Tools and vendor options, Google (checked 29 Nov 2026 on the [Interactions API reference](https://docs.cloud.google.com/gemini-enterprise-agent-platform/reference/models/interactions-api)): `tools` go into the top-level `tools` field as written, in the Interactions format (`{"type": "function", "name", "description", "parameters"}`), on every turn, a resume included. `vendor_options` accepts top-level `response_format` and `generation_config`; inside `generation_config` only `temperature`, `top_p`, `seed`, `stop_sequences`, `thinking_level`, `thinking_summaries` and `tool_choice` (the reference lists `tool_choice` inside `GenerationConfig`). The broker merges it with its own `max_output_tokens`, and the broker's value wins.
- Any other `vendor_options` key gets `422` naming the allowed keys, so the broker's own fields (model, input, background, store, service tier, stream, window options, previous id, continuation token, instructions, `max_output_tokens`) cannot be overridden. The broker checks only these keys, not their values or the tool declarations; the vendor does, and a vendor `400` becomes `422`.
- Create calls are retried only when they cannot have reached the vendor (connect errors, pool timeouts) or the vendor answered `429`. A timeout or dropped connection after the request was sent is never retried, because a second create could start a second billed job; the API then returns `502` saying the outcome is unknown. Vendor `5xx` on create is not retried either. A vendor `429` that remains after the retries is returned as `429`. Each create has a total limit of 150 seconds, each fetch one of `BROKER_POLL_FETCH_TIMEOUT_SECONDS` (90 by default); httpx timeouts apply per read only. Reads are retried by the poller on its normal backoff; fetch errors show in the job's `last_error`, and repeated vendor `404` answers or `BROKER_POLL_MAX_FETCH_FAILURES` consecutive failures fail the turn (see [States](#states)).
- Content coding: every vendor call sends `Accept-Encoding: gzip, deflate`, and the broker decodes gzip and deflate itself in bounded steps, so `BROKER_VENDOR_MAX_RESPONSE_BYTES` holds during decoding: a compressed answer is refused once its decoded size passes the limit, with at most about twice the limit in memory. An answer with any other content coding (br, zstd, compress), stacked codings or corrupt compressed data is refused: a failed fetch or cancel, an unknown outcome for a create.
- Response size: every vendor answer (create, fetch, cancel) is streamed and read up to `BROKER_VENDOR_MAX_RESPONSE_BYTES` (16 MiB by default), counted after content decoding; a larger answer is not buffered or parsed. Without content coding, a declared `Content-Length` over the limit is refused after the first 64 KiB. Oversized fetch answers are counted per turn and never count towards `BROKER_POLL_MAX_FETCH_FAILURES`. Until the fifth in a row, the turn is polled at the normal backoff and the job's `last_error` reads "BROKER_VENDOR_MAX_RESPONSE_BYTES=<limit>: oversized fetch <n> of 5 for vendor id <id>, still polling; ..."; an answer that fits resets the count. After 5 in a row the broker stops polling the turn. The job keeps its state, and its `last_error` and the turn's `error` read "BROKER_VENDOR_MAX_RESPONSE_BYTES=<limit>: polling stopped after 5 oversized fetch answers in a row for vendor id <id>; the vendor still holds the turn; set BROKER_VENDOR_MAX_RESPONSE_BYTES above <limit> and restart the broker to read it; ...". To recover, raise `BROKER_VENDOR_MAX_RESPONSE_BYTES` above the limit named in that message and restart: the turn is fetched at once. A restart with the same or a lower limit leaves it stopped and logs a warning. An inbound OpenAI event for a stopped turn triggers one fetch, which stops it again when the answer is still too large. A create over the limit is an unknown outcome; when the answer holds a complete top-level `id` string within its first 64 KiB (found by a structural scan that skips nested values and strings), the turn is kept as `queued` with that id and polled. Vendor error answers over 64 KiB, or with a refused content coding, are reported as `HTTP <status>` without the vendor's message. JSON parsing stays on the event loop (measured: a parse in a worker thread stalled the loop as long, because the parser holds the GIL), so the limit also bounds that stall, about 16 ms at the default.
- OpenAI: the adapter keeps the response's `service_tier` as the turn's `vendor_tier` and `refusal` content apart from `output_text`, and marks a failed or cancelled response with usage `undocumented`. Google: the adapter keeps `service_tier`, and marks a failed interaction `unbilled` when it has no model output or function call steps and `partial` when it has. Both treat a usage object without the input or output count (OpenAI `input_tokens`, `output_tokens`; Google `total_input_tokens`, `total_output_tokens`) as unknown counts, not zero: the turn has no usage, and its `usage_basis` is `uncounted` unless the outcome sets another one (a Google failure).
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
- `/savings` counts whole UTC days for `since`, and its costs are frozen at the prices in force when each turn finished. Turns finished before an upgrade to 1.2.0 are priced with the table loaded at that first start. Ledger rows written before 1.3 keep their values in `totals`, and turns recorded before 1.3 have no usage provenance and count as `legacy`, including any that 1.3 would treat as unconfirmed; those without usage are not counted, as in 1.2.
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
  - Long-context thresholds (the OpenAI 272K and the `gemini-3.1-pro-preview` 200K) are compared with the turn's total input tokens, cached tokens included.
  - Google: the `continuation_token` is read from the top level of a `requires_continuation` interaction.
  - Google: the `standard` tier sends `background: true` without `service_tier`.
  - Google: what a Standard response names as its `service_tier`. No value is documented and no Standard response sample exists, so a `standard` turn is confirmed only when the response names no tier; any named value, `standard` included, makes it unconfirmed. Adding the value to `EXPECTED_VENDOR_TIER` in `pricing.py` is a one-line change once a live response or the documentation shows it.
  - Google: a missing cached, thought or tool-use count in a usage object counts as 0; the documented samples leave these counts out when nothing was spent on them. Only a missing `total_input_tokens` or `total_output_tokens` makes the usage unknown.
  - Google: a failed interaction without model output or function call steps is treated as unbilled, one with such steps as partly billed (`partial`, unconfirmed). The response does not say how many calls ran.
  - Google: the ADC scope `https://www.googleapis.com/auth/cloud-platform`.
  - Price change boundaries are applied at 00:00 UTC; the vendor pages give dates without a timezone.
- Further unverified readings, not marked in the code:
  - OpenAI "272K" is read as 272,000 input tokens; 272 x 1024 (278,528) is not excluded by the page text.
  - The OpenAI window discount is applied on top of the long-context rates. The pricing page states window rates as 30 and 40 percent below Standard and does not exclude long-context requests, but it does not say so explicitly.
  - The expected vendor tier values (OpenAI `default`, Google `deferred`) come from the vendor documentation and samples; neither has been observed in a live response yet. If a live response names the tier differently, its turns show as `unconfirmed`.
  - OpenAI failed or cancelled responses with usage: the vendor does not document whether they are billed, so they are kept apart as unconfirmed (`undocumented`) with their money priced at the broker tier.
  - Google resume: the floor counts thinking tokens together with output tokens, and uses the previous turn's count only. Whether the vendor counts thinking tokens, and whether its count is cumulative over a chain of resumes, is not documented. A usage block without `total_input_tokens` or `total_output_tokens` is unknown; the resume then uses the previous turn's `max_output_tokens` as the bound ("send at least N+1").
  - The `file_search` attribute filter exemption (`key` next to `type` and `value`) follows the filter shape as the adapter knows it; it was not checked again against the vendor reference in this release.
  - The live tests use `max_output_tokens: 256`, so reasoning tokens do not end the turn as incomplete; they were not run for this release.
- Tool declarations: the credential check is by name and shape, a guard against accidental disclosure, not a guarantee, and not a secret store: do not place credentials in tool declarations at all. Not detected: a credential shorter than 32 characters in a URL without a known prefix (for example `https://host/<26-character token>/sse`), a lowercase hex credential of exactly 40 or 64 digits as a whole path segment (it has the shape of a commit or content hash), a credential in a host name label without a known prefix, an opaque credential outside a URL under an unremarkable field name, a credential split over several fields, and about 0.17 percent of random keys of 32 characters or more (see [Tool declarations](#tool-declarations)). Wrongly refused: about 0.21 percent of names and slugs, and the shapes listed there. `vendor_options` values are not inspected for credentials.
- Webhook URLs: double-encoded separators and dot segments (`%252F`, `%252e%252e`) are not refused. They matter only for a receiver that decodes the path twice.
- Vendor answers: only gzip and deflate are accepted; a vendor that ignores `Accept-Encoding` and sends br or zstd gets a refused answer (a failed fetch, an unknown outcome for a create). The stop after 5 oversized fetch answers in a row is a constant (`OVERSIZE_STOP_AFTER` in `poller.py`), not a setting. At startup a stopped turn is found through its job's `last_error`, which carries the same note; if something else overwrote that text while the turn stayed stopped, the turn is not resumed at startup, and only an inbound OpenAI event for it still triggers a fetch. No writer that does so for such a job is known. Taking the vendor id from an oversized create answer needs a complete top-level `id` string within the first 64 KiB; the documented samples of both vendors start with it, and where it sits in a large live Google answer has not been observed. The scan takes the first top-level `id`, so an answer with a second, later `id` member would differ from a full parse.
- Inbound OpenAI events for a response id that no turn has yet are answered `ignored` without keeping the `webhook-id`. Whether OpenAI repeats a delivery it got `200` for is not verified: Standard Webhooks senders retry on non-2xx answers, so a repeat is normally only an at-least-once duplicate. Without a repeat, the turn is fetched at its first scheduled poll.
- Missing input or output counts make the whole usage of a turn unknown, so a known input count of such a turn is not shown either.
- A database error in the write that records a vendor create answer rolls back the vendor id: the turn stays `submitting`, a continuation after it gets `409`, and the next startup sweep marks it failed although the vendor accepted it. A follow-up whose interrupted create could not be recorded stays `submitting` (and continuations get `409`) until the next restart.
- In the startup sweep of stored tool declarations (precise rules), a legacy URL that cannot be parsed and contains `@` or `?` is still rewritten, failing closed.
- When the first checkpoint attempt succeeds and only a second one after clearing the pending marker is blocked, the broker logs the blocked warning once although the erased content is already gone.
- Inbound OpenAI webhook ids: at most 10,000 are kept, oldest evicted first; a replay of an evicted id within the signature window schedules at most one more fetch, because the state always comes from the vendor.
- Build: the build backend and its build dependencies are pinned by version, not by file hash. uv 0.13.0 offers build hashes only as a preview feature.
- Admission limit: `--limit-concurrency 256` is set in the image command only, with no environment variable. Under sustained saturation the healthcheck can get `503` as well (see [Quickstart](#quickstart)).
- `BROKER_TRUSTED_HOSTS` uses Starlette's Host check: the Host is compared without its port, and IPv6 literal Host headers are not supported.
- Job detail shows 20 turns and 20 deliveries, the paged endpoints at most 50 per page, and tool declarations are limited to 64 levels and 262,144 bytes. These are constants, not settings.
- A `/continue` replay with the same `Idempotency-Key` returns the current job view and the reserved turn read now (`continuation`), not a stored copy of the first answer.
- A checkpoint left pending by a stop or a blocked connection is retried at every start and every 30 s. While another connection blocks it, purged or rewritten content can stay in the database files; it leaves them within about 30 s after that connection ends.
- Verified on 29 Nov 2026 and no longer marked: OpenAI `instructions` and `max_output_tokens` are create body fields in the [Responses create reference](https://developers.openai.com/api/docs/api-reference/responses/create); the Google [Interactions API reference](https://docs.cloud.google.com/gemini-enterprise-agent-platform/reference/models/interactions-api) types `system_instruction` as a string and lists `max_output_tokens` inside `GenerationConfig`.

## Security notes

- API access needs the bearer token, compared in constant time. An ASGI middleware checks it from the headers before any body is read, and limits body size (`BROKER_MAX_BODY_BYTES`, 64 KiB for `/webhooks/openai`) by `Content-Length` and while reading, so an unauthenticated client cannot make the broker buffer a large body. The whole body must arrive within `BROKER_BODY_READ_TIMEOUT_SECONDS` (`408` otherwise), `/health` never reads one, and unsupported methods on public paths get `405` before any read. Run the broker behind a TLS reverse proxy; `compose.yaml` binds to `127.0.0.1` only. Enforce the Host on the proxy, and optionally in the broker with `BROKER_TRUSTED_HOSTS`; trailing-slash redirects are off, so no `Location` is built from the Host. The image limits admission with uvicorn `--limit-concurrency 256`; set an equivalent limit on the proxy or in your own uvicorn command.
- Webhook signing: each receiver has its own keys in `BROKER_WEBHOOK_ENDPOINTS`, no key is shared, and a `webhook_url` must match a registered endpoint (see [Webhooks](#webhooks)). Endpoint keys are added to the log redaction and never appear in errors, `repr`, `/health` or the startup log, which logs the endpoint count only.
- Tool declarations with credentials are refused at submit, by field name, URL shape and known credential formats, and job detail never returns credential fields (see [Tool declarations](#tool-declarations)). Each job's webhook deliveries are signed only with the keys of the registration it was submitted under.
- Vendor keys, webhook secrets and the API token come from the environment only. They are never stored in SQLite, never returned, and redacted from logs: a filter rewrites every record (`Authorization`, `x-goog-api-key` and `api-key` values, bearer values, key shapes, and every configured secret). Vendor error messages pass through a sanitiser before they are stored or returned. A test runs a full job with sentinel secrets and checks logs, responses, the outbound webhook request and the database file.
- Outbound webhooks (SSRF): `https` only by default, no credentials in the URL, an optional port allowlist, and non-canonical IPv4 forms (`2130706433`, `0x7f.1`, `0177.0.0.1`, `127.1`) are refused. The host is resolved and every address must be public: private, loopback, link-local (including `169.254.169.254`), multicast, reserved, unspecified, CGNAT `100.64.0.0/10`, IPv6 ULA, IPv6 site-local `fec0::/10`, the IPv4-mapped and IPv4-compatible forms of those, NAT64, 6to4 and Teredo are refused. URLs with dot segments (also `%2e%2e`), an encoded slash or backslash (`%2F`, `%5C`) in the path, or a backslash anywhere are refused, so the path matched against the endpoint registry is the path the receiver serves. The submit-time lookup has a total deadline (`BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS`) and at most `BROKER_WEBHOOK_DNS_CONCURRENCY` lookups in flight, so a slow resolver can neither hold requests nor fill the thread pool; a lookup keeps its slot until it really ends. The check runs at submit and again at every delivery, inside a custom network backend that connects to the vetted IP itself while TLS keeps the original hostname for SNI and certificate checks. That closes the DNS rebinding gap. httpx has no public hook for the network backend, so the broker sets it through httpx and httpcore internals; `pyproject.toml` bounds them to `httpx<0.30` and `httpcore<1.1`, and the broker refuses to start if the webhook connection pool would not use the vetting backend. The delivery client follows no redirects, ignores proxy environment variables, and never stores or sends cookies, so a cookie set by one receiver cannot reach a later callback. When a hostname resolves to a refused address, the error names the class (private, loopback, link-local and so on) but not the address, so the API cannot be used to map internal DNS names; a literal IP in the URL is echoed. `BROKER_WEBHOOK_ALLOW_PRIVATE=true` lifts the private and loopback block for local tests, but link-local targets stay refused in every mode, because that range holds the cloud instance metadata service (`169.254.169.254`): `169.254.0.0/16` and `fe80::/10`, link-local IPv4 inside IPv4-mapped, IPv4-compatible, IPv4-translated, NAT64 (`64:ff9b::/96`), 6to4 and Teredo addresses, the whole NAT64 local-use range `64:ff9b:1::/48`, and the metadata addresses outside link-local (`fd00:ec2::254` on AWS, `100.100.100.200` on Alibaba Cloud, `168.63.129.16` on Azure), at submit and at connect.
- Inbound OpenAI events are verified over the raw body with a constant-time compare and a 300 second window, and only trigger a re-fetch. `webhook-timestamp` must be 1 to 12 ASCII digits, and a verified `webhook-id` is not scheduled twice.
- Vendor answers are read up to `BROKER_VENDOR_MAX_RESPONSE_BYTES` after content decoding, gzip and deflate are decoded in bounded steps and other codings are refused, and tool declarations are bounded in depth and size, so a large or highly compressed answer or a large declaration cannot fill memory or stall the event loop for long.
- The container runs as uid 10001 on a read-only root filesystem with all capabilities dropped; data lives in the `/data` volume.
- Pinned build inputs (read on 29 Nov 2026): the `Dockerfile` pins `python:3.12-slim` (Python 3.12.16 on Debian trixie) and the uv image (0.13.0) by digest, and CI pins `actions/checkout` (v7.0.1) and `astral-sh/setup-uv` (v10.4.0) by commit SHA. Update a tag and its digest or SHA together. The build backend is pinned (`hatchling==1.33.0`), its build dependencies are pinned in `[tool.uv] build-constraint-dependencies` (`editables==0.6` included, which hatchling's editable hook asks for during `uv sync`) and recorded in `uv.lock`, a CI step installs that constraint set and fails when any requirement of the pinned backend, its hooks included, is not pinned there, CI installs uv 0.13.0 with a required checksum and runs every step with `--locked`, and the image build uses `uv sync --locked`, so a `pyproject.toml` change without a new lock fails CI and the image build. To update the backend, change both lists, run `uv lock`, commit `uv.lock`, and let that CI step confirm the list is complete.
- Configuration errors never echo the rejected value, so a mistyped secret does not end up in startup logs. Operator price file errors name the place and the rule, never a price value.
- `/health` needs no token and therefore shows only counts, ages and a status, from a cached snapshot, so an unauthenticated caller can neither read job data nor make the broker run its count queries more often than every 5 seconds.

Report vulnerabilities as described in [SECURITY.md](SECURITY.md).

## Development

```sh
uv sync --locked
uv run --locked ruff check . && uv run --locked ruff format --check . && uv run --locked mypy src && uv run --locked pytest -q
```

Vendor fixtures in `tests/fixtures/` are copied from the documentation samples; `tests/fixtures/README.md` names the source of each. Live tests are skipped unless enabled:

```sh
BROKER_LIVE_OPENAI=1 OPENAI_API_KEY=... uv run pytest -s tests/live/test_openai_live.py
BROKER_LIVE_GOOGLE=1 GOOGLE_PROJECT_ID=... GOOGLE_ACCESS_TOKEN=... uv run pytest -s tests/live/test_google_live.py
```

The OpenAI live test uses `gpt-6-luna` (the cheapest window model), a one-line prompt, `max_output_tokens: 256` and the `2h` window; the Google test uses the `deferred` tier with `max_output_tokens: 256`. Both print usage and the computed savings, and pass only when the turn completed with exactly the requested answer "ok" (stripped, in lower case and without trailing punctuation), the expected vendor tier (`default`, `deferred`) and priced usage. `BROKER_LIVE_TIMEOUT_SECONDS` bounds the wait.

## License

MIT, see [LICENSE](LICENSE).
