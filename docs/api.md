# API reference

The HTTP API of deferred-broker 1.3.1. The same routes are described by the OpenAPI schema at `GET /openapi.json` (behind the bearer token). Every route and handler is in `src/deferred_broker/api.py`, except `POST /webhooks/openai` in `src/deferred_broker/inbound.py`; authentication, body limits and the Host check run first, in `src/deferred_broker/guard.py`.

| Method | Path | Auth | Purpose |
|---|---|---|---|
| `POST` | `/jobs` | bearer | Submit a job |
| `GET` | `/jobs` | bearer | List jobs |
| `GET` | `/jobs/{id}` | bearer | Read a job |
| `GET` | `/jobs/{id}/turns` | bearer | Page a job's turns |
| `GET` | `/jobs/{id}/deliveries` | bearer | Page a job's webhook deliveries |
| `POST` | `/jobs/{id}/cancel` | bearer | Cancel the running turn |
| `POST` | `/jobs/{id}/continue` | bearer | Start a follow-up turn |
| `GET` | `/savings` | bearer | List-price savings report |
| `GET`, `HEAD` | `/health` | none | Health and poller progress |
| `GET` | `/openapi.json` | bearer | API schema |
| `POST` | `/webhooks/openai` | signature | Inbound OpenAI events (only with `OPENAI_WEBHOOK_SECRET`) |

Status codes that any route can return before its handler runs (`src/deferred_broker/guard.py`): `400` "invalid content-length" for a `Content-Length` that is not a number, `400` for a `Host` outside `BROKER_TRUSTED_HOSTS`, `401` without the bearer token, `405` for a method `/health` or `/webhooks/openai` does not serve, `408` when the body does not arrive within `BROKER_BODY_READ_TIMEOUT_SECONDS`, and `413` for a body over the limit. A request body that fails validation gets `422`. With the image, uvicorn answers `503` itself once 256 requests are in progress (see [Operations](operations.md#deploy)). Error bodies are FastAPI's `{"detail": ...}`; most details are a plain string.

All bodies are JSON. Every route except `GET` and `HEAD /health` and `POST /webhooks/openai` needs `Authorization: Bearer $BROKER_API_TOKEN`. The token is checked from the headers before any body is read, so a request without it gets `401` whatever its body. Bodies above `BROKER_MAX_BODY_BYTES` (1 MiB by default; 64 KiB for `/webhooks/openai`) get `413`, from `Content-Length` before reading or as soon as a chunked body passes the limit. A body that is not complete within `BROKER_BODY_READ_TIMEOUT_SECONDS` (30 s by default) gets `408`. With `BROKER_TRUSTED_HOSTS` set, a request with another `Host` gets `400` before auth, except `GET` and `HEAD /health`. Trailing-slash redirects are off: `/jobs/` is `404`, not a redirect to `/jobs`. Timestamps are RFC 3339 in UTC. Money values are decimal strings in USD.

## Submit a job: `POST /jobs`

```sh
curl -s -X POST localhost:8080/jobs \
  -H "Authorization: Bearer $BROKER_API_TOKEN" -H 'content-type: application/json' \
  -d '{"provider": "openai", "model": "gpt-6.2-sol", "input": "Summarise this log ...",
       "deadline_hours": 10, "max_output_tokens": 800,
       "webhook_url": "https://hooks.example.com/broker", "metadata": {"ticket": "OPS-12"}}'
```

| Field | Meaning |
|---|---|
| `provider` | `openai`, `google`, `fake` or `auto` |
| `model` | Model id. For `auto`, a map such as `{"openai": "gpt-6.2-sol", "google": "gemini-4-argon"}`; only enabled providers compete |
| `input` | Prompt text, 1 to 1,000,000 characters |
| `instructions` | Optional system text, at most 100,000 characters, sent again on every turn |
| `deadline` or `deadline_hours` | When the whole job must be done; the broker picks the tier. `deadline` is RFC 3339 with a timezone; `deadline_hours` is above 0 and at most 8784 (366 days). Send one of them, not both; without either, `tier` is required |
| `tier` | Explicit tier instead of, or together with, a deadline: openai `soonest`, `2h`, `8h`; google `standard`, `deferred`; fake accepts all five |
| `turns_expected` | Planned number of turns, 1 to 100, default 1 |
| `max_output_tokens` | At most `BROKER_MAX_OUTPUT_TOKENS`, `422` above it; the cap is sent when omitted |
| `webhook_url` | Optional, at most 2048 characters, `https` only (`http` too with `BROKER_WEBHOOK_ALLOW_HTTP=true`, for local tests), must match an endpoint registered in `BROKER_WEBHOOK_ENDPOINTS` (see [Webhooks](configuration.md#endpoint-registry-and-keys)), checked against private networks (see [Security notes](architecture.md#security-controls)). A URL with control characters, dot segments (also `%2e%2e`), an encoded slash or backslash (`%2F`, `%5C`) in the path or a backslash anywhere, a path byte in another spelling than its one accepted form (letters, digits and `- . _ ~ ! $ & ' ( ) * + , ; = : @` written literally, every other byte, such as brackets, space, `"`, `<`, `>`, a backtick, `^`, `{`, `|`, `}` or non-ASCII, percent-encoded), `%2F`, `%5C`, a `%` without two hex digits, `//` in the path, or one that httpx cannot parse, gets `422`. Hex digits of percent-encodings may be in either case |
| `metadata` | Up to 16 string pairs, keys at most 64 and values at most 512 characters |
| `tools` | Optional list of at most 128 tool declarations in the vendor's own format, sent on every turn. No credentials (see [Tool declarations](#tool-declarations)); at most 64 nesting levels per declaration and 262,144 bytes for all of them as compact JSON |
| `vendor_options` | Optional extra create fields, allowlisted per provider (see [Vendor calls](architecture.md#vendor-calls)), sent on every turn |

`tools` and `vendor_options` need a named provider; with `auto` they get `422`. They are fixed per job: `/continue` cannot change them. The fake provider accepts `tools` and ignores them, and accepts no `vendor_options` key.

A tool call with an OpenAI function tool:

```sh
curl -s -X POST localhost:8080/jobs \
  -H "Authorization: Bearer $BROKER_API_TOKEN" -H 'content-type: application/json' \
  -d '{"provider": "openai", "model": "gpt-6.2-sol", "input": "What does item 42 cost?",
       "tier": "2h", "max_output_tokens": 800,
       "tools": [{"type": "function", "name": "get_price", "description": "Price of an item",
                  "parameters": {"type": "object", "properties": {"item": {"type": "string"}},
                                 "required": ["item"], "additionalProperties": false},
                  "strict": true}],
       "vendor_options": {"tool_choice": "auto", "parallel_tool_calls": false}}'
```

When the model calls the tool, the turn ends and the job moves to `requires_action`; the turn's `tool_calls` list each call with `call_id`, `name` and `arguments`. Answer with `tool_results` on [`/continue`](#continue-post-jobsidcontinue).

### Tool declarations

Tool declarations are stored with the job and shown in job detail to every holder of the broker token, so a declaration that carries a credential is refused with `422` before anything is stored or sent. The message lists paths such as `tools[0].authorization` (at most five, then "and N more") and never a value. Field names are compared lowercased with everything but letters and digits removed, so `api_key`, `API-Key` and `apiKey` are one name. Refused:

- credential-named fields with a non-empty value: `authorization`, `auth`, `headers`, `key`, `token`, `api_key`, `access_token`, `secret`, `password`, `cookie`, `credentials`, `private_key` and similar, names ending in `token`, `secret`, `password`, `apikey`, `accesskey`, `subscriptionkey`, `credential(s)`, `privatekey` or `headers`, and names containing `authorization`, `apikey`, `secret`, `password`, `credential` or `bearer`;
- URLs with userinfo, or with a credential-named query or fragment parameter (the names above, `key`, `code`, `sig`, `signature`, `sas`, `jwt`, `X-Goog-Signature`, `X-Goog-Credential`, `X-Amz-Signature`, `X-Amz-Credential`, and any name ending in `signature`). URL-named fields (`*url`, `*uri`, `endpoint`) are always checked; any other string, list elements included, is checked when its whole value is an absolute URL;
- a whole value of the form `Bearer <token>`, under any key;
- any configuration string, under any field name and in prose too, that holds a well-known credential format: `sk-` API keys, Stripe, `whsec_`, GitHub, GitLab, Slack, AWS access key ids, Google API keys and OAuth tokens, Hugging Face, npm, PyPI, Shopify, SendGrid, and JWTs. A tool `description` that quotes an example key such as `AKIAIOSFODNN7EXAMPLE` is refused, because an example and a pasted live key have the same shape;
- a URL whose path segment, query value or fragment value holds such a format or a JWT, or an opaque run that looks like a random key: 32 or more characters from the base64, base64url and hex alphabets, with hyphenated UUIDs taken out, that holds 32 or more hex digits with both letters and digits, or mixes letters and digits (or both cases) with frequent class changes. Each segment and value is percent-decoded first (`+` stays `+`), so a standard base64 key sent with `%2F` and `%2B` is checked as one run.

Accepted inside URLs: hyphenated UUIDs, dates, version strings, kebab-case and snake_case slugs, CamelCase names (a run counts as a name when at least 70 percent of its letters and digits form words), and a whole path segment that is a lowercase SHA-1 or SHA-256 digest (40 or 64 hex digits, optionally `sha1:` or `sha256:`, or `sha512:` with 128), taken for a commit or content hash. Refused although they are not credentials, because the rule cannot tell them from a key: a 32-character hex id or MD5 without hyphens (use the hyphenated UUID form), an uppercase hex digest, a hex digest as a query or fragment value, an IPFS CID, and any base64 value. A `data:` URL (an image passed inline, for example the image generation tool's `input_image_mask.image_url`) is content, not an address: no URL rule applies to it, only the known formats.

Measured on seeded random samples, 4,000 per shape, each given as a percent-encoded query value and as a path segment: missed are 0.17 percent of standard base64 keys of 32 characters, 0.05 of 40, 0.03 of 44 and none of 64, 0.05 percent of 40-character AWS-style secret keys, 0.03 percent of base64url and of base62 keys, 0.6 and 0.9 percent of lowercase and uppercase base36 keys, and no hex key as a query value: 0.17 percent of all 44,000. As a whole path segment, lowercase hex keys of exactly 40 or 64 digits are accepted as digests (5.8 percent of hex keys of 32 to 64 digits). Wrongly refused are 0.07 to 0.25 percent of generated CamelCase names with digits, 0.23 to 0.25 percent of kebab-case and snake_case slugs with digits and versions, 0.5 percent of slugs around a CamelCase name, and no dotted names: 0.21 percent of all 32,000.

Exceptions: values under schema keys (`parameters`, `input_schema`, `output_schema`, `response_schema`, `json_schema`, `schema` and the like, in any spelling such as `parametersJsonSchema` or `inputSchema`) are not inspected, so a function parameter called `password` or `token` is fine; and `key` inside an attribute filter object (`type` `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in` or `nin` with a `value`) is an attribute name, not a credential. Job detail never returns such fields: credential fields are left out, and URL credentials, known formats and `Bearer` values show as `REDACTED`. There are no secret references, so tools that need credentials (for example an MCP server with auth) cannot be used through the broker. The check is by name and shape; see [Limits](limits.md).

Optional header `Idempotency-Key` (1 to 255 characters): the key is stored with the job and is unique. A repeat with the same key returns the existing job with `200` instead of submitting again, whatever its state (also `submitting`, or `failed` with an unknown outcome or a vendor `5xx`), with one exception: when the create provably started nothing, the key is released. That is the case when the vendor refused the create with a definite `4xx`, and when the broker never sent it because every attempt failed before its request was written (no free connection in the pool, no TCP or TLS connection, a proxy that refused the tunnel, or no Google access token; `usage_basis` `not_sent`), also when a `429` came before the unsent attempts (the `429` is then reported). Vendor calls wait at most 10 s for a free connection in the pool, so a create whose three attempts all found no connection ends as not sent within about 93 s, before the 150 s create limit. A proxy that answers `CONNECT` only after a long wait ends as a read timeout and stays an unknown outcome, which keeps the key. The failed job stays on record without the key, and a repeat with the same key submits again and can create a new job. The body of a repeat is not compared with the first one; use a new key for a new request.

`202` returns the job with `tier`, `decision` (why this tier), `deadline`, `worst_case_finish` (now plus target hours times turns; `null` on a best-effort tier, see [Tier choice](savings.md#tier-choice)) and `estimated`. For the request above:

```json
{"standard_cost_usd": "0.008012", "tier_cost_usd": "0.004807", "savings_usd": "0.003205",
 "savings_pct": 40.0, "note": null,
 "token_estimate": {"input_tokens_per_turn": 6, "output_tokens_per_turn": 800, "turns": 1,
   "method": "input: characters / 4 (rough heuristic); output: max_output_tokens as an upper bound; one turn is priced, then multiplied by turns_expected; no cache or thinking tokens assumed"}}
```

`422` when the request is invalid or the requested tier does not meet the deadline (a best-effort tier stays a candidate for any deadline in the future, so this happens with an explicit tier); the message names the fastest option, for example `no tier meets the deadline (4.0h for 1 turn(s)); fastest option is openai/soonest, best effort without a vendor completion target`. A vendor that rejects the request gives `422` (vendor 400, 404, 422), `429` (vendor 429 after the create retries) or `502` (anything else) with the sanitised vendor message. Only a `2xx` answer is a vendor answer. Any other status, a redirect included, is final once its headers arrive; its diagnostic body is read within 64 KiB and 32 nesting levels and is optional, so a body that times out or cannot be parsed keeps the status (a `4xx` create is still a refusal). A create that failed before its request was written is retried, and the create series counts as not sent only when every attempt was. A vendor create has a total limit of 150 seconds (`api.py` `_vendor_create`). When it runs out after the answer named the turn, the turn is kept under that id, `queued` and polled; while the broker waited to retry after a `429`, the answer is `429` "vendor create answered HTTP 429 and was not accepted within 150 s; nothing started"; while it waited after attempts that could not be sent, `502` "vendor create could not be sent within 150 s; nothing was sent" (both started nothing, at zero cost); otherwise `502` "vendor create did not answer within 150 s; outcome unknown, check the vendor console". An unexpected adapter error and a `2xx` create answer the broker cannot use without a complete vendor id (not JSON, a refused or corrupt coding, a broken body, nested deeper than 128 levels) give `502` saying the outcome is unknown, because the vendor may have started the turn. The job is written in state `submitting` before the vendor call, so in each of these cases it stays stored as `failed` with the same message in `last_error`, and a job with a `webhook_url` gets a `job.failed` delivery, written in the same transaction. A create answer that the broker cannot read to its end (too large, a broken compressed stream, a broken connection, invalid JSON, or fields that cannot be read) gives `202` instead when its decoded start holds a complete top-level vendor id: the job and turn are `queued`, the vendor id is kept and polled at once, the `Idempotency-Key` stays bound, and `last_error` reads "create answer for vendor id X could not be read: ...; the vendor accepted the turn, its status is unknown" for an answer that could not be read to its end, or "create answer for vendor id X could not be parsed (...)" for one whose other fields could not be read, until the state changes.

Webhook URL checks at submit: without `BROKER_WEBHOOK_ENDPOINTS`, a `webhook_url` gets `422` naming that variable; a URL that matches no registered endpoint gets `422` "webhook_url rejected: it matches no endpoint in BROKER_WEBHOOK_ENDPOINTS" without a DNS lookup. The host is then resolved within `BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS`, with at most `BROKER_WEBHOOK_DNS_CONCURRENCY` lookups in flight; a lookup past the deadline, or no free lookup slot before it, gives `503` with `Retry-After: 5`, because the fault is on the broker's side, not in the URL. Retry later.

## Read a job: `GET /jobs/{id}`

```sh
curl -s localhost:8080/jobs/job_5f0c... -H "Authorization: Bearer $BROKER_API_TOKEN"
```

Returns state, `overdue`, `deadline_missed`, tier, `decision` (see [Tier choice](savings.md#tier-choice)), `worst_case_finish`, `estimated` (the submit estimate), metadata, `tools` (credential fields left out, see [Tool declarations](#tool-declarations)), `vendor_options`, `last_error` (sanitised), `turn_count`, `webhook` (`url`, `endpoint`, `deliveries`, each with `id`, `event_type`, `state`, `attempts`, `last_status`, `last_error` and `delivered_at`, and `delivery_count`; `endpoint` is the registered prefix the job's deliveries are signed under, see [Webhooks](configuration.md#endpoint-registry-and-keys)), and `turns[]`, each with `seq`, `vendor_id`, `state`, `vendor_status`, `vendor_tier` (the service tier the vendor says it used, as the vendor names it), `output_text`, `refusal` (an OpenAI refusal explanation, kept apart from the output), `tool_calls`, `usage` (token counts as the vendor reported them; a count is valid only as an integer from 0 to 10^12, and any other value, or counts that contradict each other, make the whole usage unknown, `null`, while the vendor id and the outcome are kept), `usage_basis`, `billing` (see [Savings method](savings.md#savings-method)), `cost` (`standard_cost_usd`, `tier_cost_usd`, `savings_usd`, `savings_pct`, or nulls with a `note` such as `"price unknown"` or `"token count unknown"`; a priced unconfirmed turn carries the note "estimate at the requested tier's prices; the vendor has not confirmed this amount"; `savings_usd` and `savings_pct` are shown for confirmed turns; an unbilled turn shows `savings_usd` `0.000000` and `savings_pct` `null` (its standard cost is 0); and are `null` for an unconfirmed turn and a running turn, whose cost is an estimate), `cost_basis` (`ledger`: the cost the savings ledger froze when the turn finished, so a later price table does not change it; `estimate`: priced from the current table, for a turn that is still running and has usage; `null` when there is no cost; a finished turn whose stored ledger charge is missing or inconsistent shows `billing`, cost and savings and `cost_basis` `null` with the note "ledger charge missing: this turn's stored record is inconsistent; reconcile the database", and is not priced again by the view), `error`, `overdue`, `max_output_tokens`, `submitted_at`, `finished_at` and `next_poll_at`. Vendor keys and vendor headers are never returned.

`turns` holds at most the latest 20 turns and `webhook.deliveries` at most the latest 20 deliveries, both oldest first, so the size of the answer does not grow with a job's history; `turns[-1]` is always the latest turn. `turn_count` and `webhook.delivery_count` give the totals. The job's `overdue` is the flag of its latest turn, also when that turn is not among the 20 shown; an earlier turn that was overdue does not set it. `deadline_missed` is computed over every turn the vendor accepted. Every response that returns the job view (submit, replay, cancel, continue) has the same shape. Page the rest:

- `GET /jobs/{id}/turns?after_seq=<0 to 2**63 - 1, default 0>&limit=<1 to 50, default 20>` returns `{"turns": [...], "next_after_seq": ...}`: turns with a `seq` above `after_seq`, oldest first, in the job detail's turn shape. Pass `next_after_seq` as `after_seq` for the next page; it is `null` on the last page.
- `GET /jobs/{id}/deliveries?cursor=<opaque>&limit=<1 to 50, default 20>` returns `{"deliveries": [...], "next_cursor": ...}`, oldest first, in the job detail's delivery shape. Pass `next_cursor` as `cursor`; it is `null` on the last page.

Both need the bearer token and give `404` for an unknown job and `422` for a bad parameter or cursor, an `after_seq` above 2**63 - 1 included, and a cursor whose time does not fit a finite float.

`overdue` is never set for a turn on a best-effort tier (OpenAI `soonest`, Google `standard`), because the vendor gives it no completion target. `deadline_missed` uses only the caller's deadline and is `false` for a job without one. For a job in a final state, `requires_action` or `requires_continuation`, it is `true` when the last turn the vendor accepted finished after the deadline (a follow-up the vendor refused, or one lost to a broker stop, does not count); a job that waits for you is judged by that turn, because the broker cannot speed you up. For any other job it is `true` once the deadline has passed.

## List jobs: `GET /jobs`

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

## Cancel: `POST /jobs/{id}/cancel`

```sh
curl -s -X POST localhost:8080/jobs/job_5f0c.../cancel -H "Authorization: Bearer $BROKER_API_TOKEN"
```

Forwarded to the vendor only while the job is `queued` or `in_progress` and its latest turn has a vendor id; `409` otherwise, `409` when the job's provider is no longer configured, and `409` with the vendor message when the vendor refuses with a `4xx`. Any other vendor error gives `502`. If the vendor accepts but has not finished, the job shows `cancelling` until the poller sees the outcome. A cancel can lose the race: the job then ends `completed`. A vendor cancel that has not answered after 30 seconds gives `502` and leaves the job as it was; the poller records the outcome if the vendor did cancel. While a cancel or continue holds a job, the poller does not wait for it: it polls that job again a few seconds later, so other jobs are not delayed.

## Continue: `POST /jobs/{id}/continue`

```sh
curl -s -X POST localhost:8080/jobs/job_5f0c.../continue \
  -H "Authorization: Bearer $BROKER_API_TOKEN" -H 'content-type: application/json' \
  -H 'Idempotency-Key: 6f1c2e1a-continue-1' \
  -d '{"after_turn": 1, "tool_results": [{"type": "function_call_output", "call_id": "call_abc123", "output": "{\"price\": 9.99}"}]}'
```

Starts a new turn on the same job, with the same provider, model, tier, `tools` and `vendor_options`, back to `queued`. Allowed from `requires_action` (tool results or new input), from `completed` (new `input`), and on Google from `requires_continuation` without `input` or `tool_results` (a resume). Send `input` or `tool_results`, not both. `409` from any other state. Unknown body fields get `422`.

| Field | Meaning |
|---|---|
| `after_turn` | Required. The `seq` of the job's latest turn as you last saw it |
| `input` | New input text, at most 1,000,000 characters |
| `tool_results` | At most 128 `{"type": "function_call_output", "call_id", "output"}` items |
| `max_output_tokens` | Optional, at most `BROKER_MAX_OUTPUT_TOKENS` |
| `accept_unknown_outcome` | Optional, default `false`. Set it to `true` to continue past a turn whose create outcome is unknown (see below) |

`after_turn` is required: the `seq` of the job's latest turn as you last saw it, in any state (`turns[-1].seq` in the job view). Missing or below 1 gets `422`. When it is not the latest turn, because another continue came first or the last attempt failed, the answer is `409` "after_turn A is not the latest turn of this job: the latest is turn N (state) ...", and nothing is sent. While the latest turn is still `submitting` (the first turn while `POST /jobs` waits for the vendor, or a follow-up whose interrupted create could not be recorded), the answer is `409` "turn N is still submitting: the broker has no outcome for its vendor create yet, ... read the job again later", because the vendor may have accepted that create and a turn after it could bill twice. Both checks run when the request arrives, so such a request gets its `409` at once instead of waiting for the job's lock, and run again under the lock. Continue and cancel are serialised per job, so of two concurrent continues with the same `after_turn` one starts a vendor turn and the other gets `409`: one decision of the caller starts one vendor turn. A repeat with the same `Idempotency-Key` still waits for the first request and answers with its turn.

Unknown create outcome: the vendor chains a follow-up on the newest turn it accepted. When an attempt after that turn failed without a definite vendor refusal (a create that timed out or failed in a way that does not prove a refusal, a request that ended while the create was outstanding, or a follow-up the startup sweep failed), the vendor may have accepted that create, and a new continuation on the same predecessor could start and bill a second vendor turn. The broker cannot tell a deliberate retry from a request that raced the failure, so it answers `409` "turn N failed with an unknown create outcome: the vendor may have accepted it as a follow-up of turn P, and this continuation is sent after turn P as well, so it could start and bill a second vendor turn; check the vendor console, and to continue anyway send accept_unknown_outcome true", unless the request sets `accept_unknown_outcome: true`. The check runs under the job's lock against what is recorded at that moment. A turn the vendor refused with a definite `4xx` needs no field, nor does a follow-up the broker could not send at all (for example when refreshing the Google credentials failed before any request existed): that turn is recorded `failed` with "turn N was not sent to the vendor, so it started nothing", with `usage_basis` `not_sent` and billing `unbilled` at zero cost (note "not sent to the vendor, so not billed"), counted in `/savings` `unbilled_turns`. Once a later turn is accepted by the vendor the earlier unknown attempt no longer counts.

Other refusals, checked before anything is stored or sent: `409` "follow-ups are not supported for this job" (the provider is no longer configured, or the tier takes no follow-ups), `409` "tool_results are accepted only in requires_action", `409` "the vendor returned no continuation token" on a Google resume, `422` "resume of requires_continuation takes no input", `422` "send either input or tool_results", and `422` for a `max_output_tokens` above `BROKER_MAX_OUTPUT_TOKENS`.

`202` returns the current job view plus `continuation`: `{"seq": N, "state": "<turn state>", "turn": {...}}`, the turn this request reserved, in the job detail's turn shape. It is read by the turn's id, so it shows the request's own turn also after later turns, and once that turn is no longer among the latest 20 in job detail.

Optional header `Idempotency-Key` (1 to 255 characters, else `422`), unique per job: the same key on another job is independent, and keys on `/continue` are separate from those on `POST /jobs`. A repeat with the same key and an identical body (`after_turn` included) answers `200` with the current job view and the `continuation` of the turn that key reserved, and makes no vendor call, also while the first request is still running (it waits for it). When that turn is still `submitting`, the repeat gets the same `409` as above, ending "nothing was sent again". The same key with a different body or `after_turn` gets `422`. The same key whose turn ended failed before the vendor accepted it gets `409` and nothing is sent again. The answer describes that turn as it ended, with the vendor's answer in brackets: "which the vendor refused, so it started nothing (vendor answer: ...)", "which was not sent to the vendor, so it started nothing", or "which ended failed without a vendor id the broker could record; the vendor may have started and billed it". It ends with exactly one instruction, for the job as it is now, not as it was when the key was used: "To continue, send after_turn N with a new Idempotency-Key", followed by " and accept_unknown_outcome true (turn M has an unknown create outcome)" only when a new continuation would skip such a turn; or "Turn N is still submitting; read the job again later"; or "The job is S now; read it again before you continue". Keys on `/continue` are never released. `accept_unknown_outcome` is part of the request digest like every other body field; `false` and an absent field give the same digest.

The new turn is stored as `submitting` before the vendor call, with the key, `after_turn` and a SHA-256 digest of the request (no request text), and the job keeps its state until the vendor accepts it. Vendor errors map to status codes as on submit. The turn is then stored as `failed` and stays the job's latest turn; the job keeps its state and its `updated_at` becomes the failure time. The turn's `error` and the job's `last_error` record what happened, without an instruction: "the vendor refused turn N, so it started nothing", "turn N was not sent to the vendor, so it started nothing", or "the outcome of turn N is unknown: the vendor may have started and billed it, but the broker does not track it; check the vendor console", followed by "; vendor answer: ...". The HTTP answer of the failing request ends with the same record and one instruction: "to continue, send after_turn N" (with " with accept_unknown_outcome true" when a continuation after it would still skip an attempt with an unknown outcome), or, after an unknown outcome, "to continue anyway, send after_turn N with accept_unknown_outcome true". The vendor call still chains on the last turn the vendor accepted. A create answer that the broker cannot read to its end but whose decoded start holds a complete vendor id is handled as on submit: `202`, turn `queued`, id kept and polled.

A request that ends while the vendor create is outstanding (the client went away, the server is stopping) is recorded before the cancellation completes, by how far the create got (the 150 s create limit is described on `POST /jobs`):

- After the vendor's create answer named the turn (a complete vendor id in its decoded start): the turn is kept under that id, `queued` and polled, the job is `queued`, and the `Idempotency-Key` stays bound.
- While the broker waited to try the create again, after a `429` or an attempt that could not be sent: the create started nothing. It is recorded at zero cost as refused (`usage_basis` `unbilled`) or `not_sent`. On `POST /jobs` the error reads "the request was cancelled while the broker waited to try the create again; the vendor answered HTTP 429, so it started nothing" (or "no attempt could be sent"); a follow-up records "the vendor refused turn N, so it started nothing; the request was cancelled while the broker waited to try the create again; the vendor answered HTTP 429" (or "turn N was not sent to the vendor, so it started nothing; ...; no attempt could be sent"). A first create's `Idempotency-Key` is released, and a continuation after such a follow-up needs no `accept_unknown_outcome`.
- While the Google credentials are fetched or refreshed, before any request: recorded as not sent, as above.
- While httpx waits for a free connection in the pool: recorded as an unknown outcome, because the broker cannot tell that wait from a request already written. The key stays bound and a continuation after such a follow-up needs `accept_unknown_outcome`.
- Anywhere else in an attempt, the request may have been written, so the outcome is unknown. A follow-up turn is stored `failed` with "the outcome of turn N is unknown: ...; the request was cancelled before the vendor answered the create", the job keeps its state and its `last_error` gets the same text. On `POST /jobs` the job and its turn fail with "the request was cancelled before the vendor answered the create; outcome unknown, check the vendor console", `job.failed` is queued and the `Idempotency-Key` stays bound.

A hard stop of the process is handled by the startup sweep (see [States](architecture.md#states)).

A Google resume sends the vendor's continuation token and a `max_output_tokens` that must be higher than the tokens the previous turn generated, because the vendor asks for a value higher than the tokens generated so far. The broker counts output plus thinking tokens from the previous turn's usage. Without `max_output_tokens` it sends double the previous turn's value, capped at `BROKER_MAX_OUTPUT_TOKENS`, and refuses with `409` naming `BROKER_MAX_OUTPUT_TOKENS` only when that value is not higher than the generated count; a turn that used the cap but generated fewer tokens resumes at the cap. An explicit value at or below the count gets `422` "send at least N". When the vendor reported no token count for the previous turn, its `max_output_tokens` is the bound instead, and the messages say so. Submit with a `max_output_tokens` below the cap to leave room for resumes. Each turn shows the `max_output_tokens` it was sent with; a value above `BROKER_MAX_OUTPUT_TOKENS` gets `422`.

A job row marked as holding rewritten tool declarations gets `409` "cannot continue this job: its stored tool declarations are marked as rewritten, so a follow-up would not send the declarations the job started with; submit a new job". No path of this release marks a row; the check fails closed for a row changed outside the broker, and the column cannot be empty (`NOT NULL`).

OpenAI follow-ups send `previous_response_id` and reuse exactly what the first turn sent: model, `service_tier: "default"`, background setting, window, and the `continuation_id` (`broker-<job id>`) only if the first turn had one (`turns_expected > 1`), as the vendor asks for queue priority. They send `instructions`, `tools` and `vendor_options` again, as the OpenAI function calling guide does with `previous_response_id`. Google follow-ups, a resume included, send `previous_interaction_id` with `background: true` and `store: true`, plus `service_tier: "deferred"` on the `deferred` tier (the `standard` tier sends no `service_tier`), and send `instructions`, `tools` and `vendor_options` again because Google does not carry turn-scoped fields over.

## Savings: `GET /savings?since=<RFC 3339>`

```sh
curl -s 'localhost:8080/savings?since=2026-11-01T00:00:00Z' -H "Authorization: Bearer $BROKER_API_TOKEN"
```

`totals` per provider and tier: `jobs`, `turns`, `unpriced_turns`, `tokens` (input, cached input, output, thinking, tool use), `standard_cost_usd`, `actual_cost_usd` and `savings_usd`, plus `price_table_date`, `operator_price_version` (`null` without an operator price file) and a note that the figures are list-price savings from vendor usage, not invoice figures. `totals` counts confirmed usage only (see [Savings method](savings.md#savings-method)). Turns kept out of it are listed in `unconfirmed`, per provider and tier: `unconfirmed_turns`, `unknown_amount_turns` (the unconfirmed turns whose amount is unknown: no token counts, or no price), `unbilled_turns` (outcomes the vendor documents as not billed, and creates the broker never sent), `partial_estimate_standard_usd` and `partial_estimate_requested_tier_usd`. The two money fields are a partial sum of estimates at standard and at requested-tier prices over the unconfirmed turns whose amount is known. They are not savings and not a bound in either direction: the vendor has not confirmed these amounts, and turns of unknown amount are left out.

The report is computed from the savings ledger (see [Savings method](savings.md#savings-method)), so it stays the same after a [retention purge](operations.md#retention). `since` counts whole UTC days: the day that contains `since` and every later day. `counted_from` gives the start of that day (`null` without `since`); `since` is echoed in UTC. A job counts in `jobs` on the UTC day of its first confirmed turn, so a `since` that splits a multi-day job counts its later turns but not the job. The ledger is read in one query in a worker thread, off the event loop.

## Health: `GET /health` and `HEAD /health`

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

## API schema: `GET /openapi.json`

The OpenAPI schema of the routes, behind the bearer token like every other route. There is no docs UI.

## OpenAI webhook receiver: `POST /webhooks/openai`

Enabled only when `OPENAI_WEBHOOK_SECRET` is set (otherwise `404`). `POST` only: other methods get `405` with `Allow: POST` before any read. Point an OpenAI project webhook endpoint at `https://<your host>/webhooks/openai`. The broker verifies the signature over the raw body, then only schedules an immediate re-fetch of that response id through the adapter (`{"status": "scheduled"}`). It never takes state from the event payload and never waits for the job's lock. The re-fetch request is stored with the turn and stays open until a fetch that started after it is recorded (a failed fetch closes it too): a cancel or continue that holds the job and reschedules the turn does not push the fetch back, and after a restart the turn is polled first. Other event types and events for a turn that already finished return `200` with `{"status": "ignored"}`. An event for a response id that no turn has (yet) also returns `ignored`, but its `webhook-id` is not kept, so a repeat of the same delivery is handled again, for example once the create that returns the id has been recorded. A bad or stale signature, or a `webhook-timestamp` that is not 1 to 12 ASCII digits, returns `400`. Any other verified `webhook-id` is kept for 660 s (twice the 300 s tolerance plus 60 s), so a vendor retry or a replay of the same delivery returns `200` with `{"status": "duplicate"}` and schedules nothing. At most 10,000 ids are kept, oldest evicted first; ids longer than 128 characters are kept as their SHA-256.


## Webhook events

On every final state and on `requires_action` and `requires_continuation`, the broker queues a delivery in SQLite and posts the event below. That includes `job.failed` for a job whose initial create failed (a vendor `4xx`, a `429` after the retries, an unknown outcome) and for a job the startup sweep fails, written in the same transaction as the failure and never twice.

```json
{"type": "job.completed", "job_id": "job_5f0c...", "state": "completed",
 "created_at": "2026-11-28T10:00:00Z",
 "summary": {"provider": "openai", "model": "gpt-6.2-sol", "tier": "8h", "turns": 1,
             "overdue": false, "deadline_missed": false, "error": null,
             "metadata": {"ticket": "OPS-12"}}}
```

`metadata` is the job's own string map from submit. No links, and no output text unless `BROKER_WEBHOOK_INCLUDE_OUTPUT=true`. Headers follow [Standard Webhooks](https://github.com/standard-webhooks/standard-webhooks): `webhook-id`, `webhook-timestamp` and `webhook-signature: v1,<base64 HMAC-SHA256 of "{id}.{timestamp}.{body}">`, one space-separated `v1,` value per key of the receiver's endpoint (see [Endpoint registry and keys](configuration.md#endpoint-registry-and-keys)). Signing and the delivery loop are in `src/deferred_broker/webhooks.py`. A `2xx` reply is success; redirects are not followed and count as a failure; the response body is not read; cookies are never stored or sent. Each attempt, DNS lookup and connect included, must finish within `BROKER_WEBHOOK_TIMEOUT_SECONDS` in total. Up to `BROKER_WEBHOOK_CONCURRENCY` deliveries run at once and the dispatcher never waits for a running one, so a slow receiver holds one slot and delays no other job. Failed deliveries retry with exponential backoff and full jitter until `BROKER_WEBHOOK_MAX_ATTEMPTS` or `BROKER_WEBHOOK_MAX_AGE_SECONDS` is reached. The age is checked before each attempt: a delivery older than `BROKER_WEBHOOK_MAX_AGE_SECONDS`, also after downtime, is failed with "not sent" before it is signed or a connection is opened, and its attempts are not counted. A delivery that fails for any unexpected reason is counted and backed off the same way, with only the error type recorded, so it is never retried in a tight loop. Deduplicate on `webhook-id`.

### Verify a delivery

Each receiver verifies with its own endpoint key. The snippet accepts a header with several space-separated signatures, so during a rotation it verifies with either key.

Verify a delivery:

```python
import base64, binascii, hashlib, hmac, re, time


def verify(secret: str, headers: dict[str, str], body: bytes, tolerance: int = 300) -> bool:
    """True only for a delivery signed with ``secret``; False for any malformed input."""
    msg_id = headers.get("webhook-id")
    ts = headers.get("webhook-timestamp")
    signatures = headers.get("webhook-signature")
    # 1 to 12 ASCII digits, as the broker checks inbound events: int() stays cheap.
    if not msg_id or not signatures or not ts or not re.fullmatch(r"[0-9]{1,12}", ts):
        return False
    if abs(time.time() - int(ts)) > tolerance:
        return False
    try:
        raw = secret[6:] if secret.startswith("whsec_") else None
        key = base64.b64decode(raw, validate=True) if raw is not None else secret.encode()
    except binascii.Error:
        return False
    mac = hmac.new(key, f"{msg_id}.{ts}.".encode() + body, hashlib.sha256).digest()
    expected = ("v1," + base64.b64encode(mac).decode()).encode()
    # Compared as bytes: compare_digest refuses str with non-ASCII characters.
    return any(hmac.compare_digest(s.encode(), expected) for s in signatures.split())
```

Pass the headers as a plain `dict` with lowercase names, or as your framework's case-insensitive header mapping (anything with `.get`).

The snippet also takes a raw (non-`whsec_`) secret as UTF-8 bytes, as `OPENAI_WEBHOOK_SECRET` does. The same scheme verifies inbound OpenAI events. The secret handling (`whsec_` prefix, then base64) and the 300 second tolerance in both directions come from the OpenAI Python SDK (`src/openai/lib/_webhooks.py`) and the Standard Webhooks spec that the OpenAI webhook guide points to; the OpenAI docs text itself does not state them.
