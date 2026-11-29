# Changelog

All notable changes to this project are documented in this file. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.3.1] - 2026-11-29

### Security

- The credential check on tool declarations at `POST /jobs` and the redaction in job detail no longer write out the path of every field. Each path repeated every key above it, and a key that is not a plain name is written with escapes, so one admitted declaration at the limits (256 KiB, 64 levels: 63 objects keyed by 64 private use characters around a list of integers) took about 4.7 GiB of allocations and 1.2 s CPU at submit, 3.5 GiB peak RSS, and the same again on every read of the job's detail (measured on Python 3.12). A path is now written out only for the fields a refusal names: the same declaration takes 0.03 MiB beyond the parsed request and 0.04 s at submit, and 1 MiB in job detail, the copy it shows. The depth check before it keeps one entry per open container instead of one per value: 31 MiB before, now under 0.1 MiB, for one tool of 500,000 integers, which the default 1 MiB body limit lets through to that check. The same declarations are refused, with the same message, and redacted as before.
- The URL checks on tool declarations no longer go through the cache of `urllib.parse.urlsplit`, which kept the last 128 checked URLs alive after their requests: up to 64 MiB per process, or 256 MiB when the URLs hold characters outside the Basic Multilingual Plane.
- The credential check on tool declarations at `POST /jobs` and the redaction in job detail no longer take quadratic time on a value shaped like many JWT starts (`-eyJ` repeated). One such declaration at the 256 KiB limit is admitted and held the event loop for about 18 s at submit and again on every read of the job's detail; both now take under 0.1 s. JWTs are matched by their own pattern, and the same values are refused and redacted as before.

### Changed

- The CI smoke test reads the broker's JSON answers with `jq` instead of piping them into `python3`.

## [1.3.0] - 2026-11-29

First public release. deferred-broker is a small HTTP service that sends LLM work to the discounted deferred tiers of OpenAI (Responses API background requests with a `2h` or `8h` completion window) and Google (Interactions API with the Deferred tier), picks the cheapest tier that still meets a deadline, polls the vendor until each turn is done, and reports list-price savings from the usage the vendor returns. One container, SQLite, MIT licence.

Highlights:

- One job API over both vendors, with a fixed state machine, tool calls and follow-up turns (`/continue` with `after_turn`, an optional `Idempotency-Key`, and an explicit `accept_unknown_outcome` before a turn that could bill twice).
- A savings ledger that prices every finished turn once and keeps confirmed vendor usage apart from unconfirmed estimates.
- Signed webhooks (Standard Webhooks) with a key set per registered receiver, SSRF protection at submit and at connect, and bounded vendor answers.
- A fake provider for trying the API without vendor keys.

Pre-release databases (schema versions 1 to 9, from 1.1, 1.2 and earlier 1.3 builds) are not upgraded: the broker refuses them at start with exit status 1 and leaves the file unchanged. Start with a fresh database (a new `BROKER_DB_PATH` or an empty volume). A new database is created at schema version 10 in one step.

The entries below compare 1.3.0 with the unpublished 1.2.0 build.

### Security

- The image applies the Debian security updates at build time (`apt-get upgrade` in the runtime stage), because the pinned base image can lag them; at release this brings libzstd1 to 1.5.7+dfsg-1+deb13u1 (CVE-2026-124851, HIGH). Builds at different times are therefore no longer byte-identical.
- Outbound webhooks are signed per endpoint, as Standard Webhooks requires. `BROKER_WEBHOOK_ENDPOINTS` registers each receiver as a URL prefix with its own `whsec_` keys (1 to 4 per endpoint, 24 to 64 bytes each, at most 64 endpoints, no key listed twice). Every listed key signs each delivery, so a key can be rotated without downtime. One receiver can no longer forge deliveries that another accepts.
- Each job records the registration its `webhook_url` matched at submit (`webhook.endpoint` in job detail, the registered prefix), and every delivery of the job is signed with that registration's keys as configured when the delivery is sent. Signing never moves to another registration: when the recorded one is removed, the job's deliveries fail with "the webhook endpoint this job was submitted under is no longer registered in BROKER_WEBHOOK_ENDPOINTS; not sent", without being signed or sent and without a retry, even when a broader prefix still covers the URL; a more specific prefix added later does not take over existing jobs either: when it covers a job's `webhook_url`, that job's pending and later deliveries fail permanently with the reason "the webhook_url is now covered by another endpoint in BROKER_WEBHOOK_ENDPOINTS than the one this job was submitted under; not sent", without being signed or sent. A job without a recorded registration is never sent. A prefix that is only respelled (host case, default port, trailing slash) is still the same registration.
- Tool declarations that carry credentials are refused with `422` at `POST /jobs`: credential-named fields (`authorization`, `headers`, `key`, `token`, `api_key`, names ending in `token`, `secret`, `password`, `apikey`, `accesskey`, `subscriptionkey` and similar), URLs with userinfo or a credential query or fragment parameter (`key`, `sig`, `jwt`, `X-Goog-Signature`, `X-Amz-Signature`, names ending in `signature` and similar), any string value that is such a URL, and `Bearer ...` values. The message names paths such as `tools[0].authorization`, never a value. Function schemas (`parameters`, `input_schema`, `parametersJsonSchema` and other spellings) are not inspected. Job detail never returns such fields.
- Tool declarations are also refused when a configuration string holds a well-known credential format, in any field and in prose too (a `description` that quotes an example key is refused): `sk-` API keys, Stripe, `whsec_`, GitHub, GitLab, Slack, AWS access key ids, Google API keys and OAuth tokens, Hugging Face, npm, PyPI, Shopify, SendGrid, and JWTs. Inside a tool URL, each path segment, query value and fragment value is percent-decoded first (`+` stays `+`) and refused when it holds such a format or a JWT, or an opaque run of 32 or more base64, base64url or hex characters that looks random. Hyphenated UUIDs, dates, version strings, slugs, CamelCase names and a whole path segment that is a lowercase SHA-1 or SHA-256 digest (40 or 64 hex digits, optionally `sha1:` or `sha256:`, or `sha512:` with 128) are accepted. Still refused although not credentials: a 32-character hex id or MD5 without hyphens (use the hyphenated UUID form), an uppercase hex digest, a hex digest as a query or fragment value, an IPFS CID, and any base64 value. A `data:` URL (an inline image) is content, not an address: no URL rule applies to it, only the known formats. Measured on seeded random samples (4,000 per shape): 0.17 percent of 44,000 random keys missed (standard base64 of 32 characters 0.17 percent, of 64 none; lowercase and uppercase base36 0.6 and 0.9 percent), and 0.21 percent of 32,000 names and slugs wrongly refused.

- Webhook URLs and endpoint prefixes with dot segments (also `%2e%2e`), a percent-encoded slash or backslash (`%2F`, `%5C`, any case) in the path, or a literal backslash anywhere get `422` at submit and stop startup in the registry. Such a URL never matches an endpoint.
- IPv6 site-local addresses (`fec0::/10`) are refused as webhook targets, as literals, in DNS answers and at connect. `BROKER_WEBHOOK_ALLOW_PRIVATE=true` lifts this like other private space.
- Webhook deliveries never store or send cookies, so a cookie set by one receiver cannot reach a later callback.
- A request body must arrive within `BROKER_BODY_READ_TIMEOUT_SECONDS` (default 30) or the broker answers `408` and drops what it buffered. `GET` and `HEAD /health` never read a body; other methods on `/health` and `/webhooks/openai` get `405` before any read.
- The submit-time DNS lookup of a webhook host has a total deadline (`BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS`, default 5) and a cap on lookups in flight (`BROKER_WEBHOOK_DNS_CONCURRENCY`, default 8). A lookup past the deadline and a full set of lookup slots both answer `503` with `Retry-After: 5`.
- Optional Host allowlist, `BROKER_TRUSTED_HOSTS`: another Host gets `400` before auth, except on `GET` and `HEAD /health`. Trailing-slash redirects are off, so no `Location` header is built from the Host.
- The container image starts uvicorn with `--limit-concurrency 256` and `--timeout-keep-alive 5`: at 256 open connections or requests in progress, uvicorn answers further requests with `503` without running the app.
- Vendor answers are read up to `BROKER_VENDOR_MAX_RESPONSE_BYTES` (default 16 MiB) after content decoding and are not buffered or parsed beyond it. The broker sends `Accept-Encoding: gzip, deflate` and decodes gzip and deflate itself in bounded steps, so the limit holds during decoding: a compressed answer is refused once its decoded size passes the limit, with at most about twice the limit in memory. Any other content coding (br, zstd, compress), stacked codings and corrupt compressed data are refused: a failed fetch or cancel, an unknown outcome for a create. Tool declarations are bounded to 64 nesting levels each and 262,144 bytes in total, `vendor_options` to 64 levels.
- Erased content (a purge) leaves the database files only when a WAL checkpoint succeeds. A pending checkpoint is now tried at every start and every 30 s while the broker runs, whether or not `BROKER_RETENTION_DAYS` is set, until `wal_checkpoint(TRUNCATE)` succeeds.
- A delivery older than `BROKER_WEBHOOK_MAX_AGE_SECONDS` is failed before it is signed or sent, also after downtime.
- An inbound `webhook-timestamp` must be 1 to 12 ASCII digits; anything else gets the ordinary `400` instead of a `500`.
- Reproducible builds: the build backend is pinned (`hatchling==1.33.0`) with its build dependencies in `[tool.uv] build-constraint-dependencies` and recorded in `uv.lock`, `editables==0.6` included (hatchling's editable hook asks for it during `uv sync`). CI pins uv 0.13.0 with a required checksum and runs every step with `--locked`; the image build uses `uv sync --locked`. A CI step installs the constraint set and fails when any requirement of the pinned backend, its hooks included, is not pinned there.
- Startup errors quote an endpoint prefix as scheme, host, port and path only, never its userinfo or query.

### Changed

- `BROKER_WEBHOOK_SECRET` is refused: when it is set, startup fails with a message that names `BROKER_WEBHOOK_ENDPOINTS`. A `webhook_url` needs a registered endpoint: without a registry it gets `422` naming `BROKER_WEBHOOK_ENDPOINTS`, and a URL that matches no endpoint gets `422` without a DNS lookup. Endpoint keys must be `whsec_` values; raw secrets are not accepted there.
- `POST /jobs/{id}/continue` requires `after_turn`, the `seq` of the job's latest turn as the caller last saw it, in any state. Missing or below 1 gets `422`; a value that is not the latest turn gets `409`, so a second concurrent continue gets `409` and one decision of the caller starts one vendor turn.
- `POST /jobs/{id}/continue` answers `409` while the job's latest turn is still `submitting` ("turn N is still submitting: the broker has no outcome for its vendor create yet, ... read the job again later"), because the vendor may have accepted that create and a turn after it could bill twice. A replay of a key whose turn is still `submitting` gets the same `409` with "nothing was sent again".
- A `/continue` request that ends while the vendor create is outstanding (the client went away, the server is stopping) records an unknown outcome before the cancellation completes: the follow-up turn is stored `failed` with "the outcome of turn N is unknown: ...; the request was cancelled before the vendor answered the create", the job keeps its state and its `last_error` gets the same text. On `POST /jobs` the job and its turn fail with "the request was cancelled before the vendor answered the create; outcome unknown, check the vendor console", `job.failed` is queued and the `Idempotency-Key` stays bound. A hard stop is still handled by the startup sweep.
- A failed follow-up stays the job's latest turn. To continue after it, send `after_turn` with that failed turn's `seq`; the vendor call still chains on the last turn the vendor accepted.
- `GET /jobs/{id}/turns` takes `after_seq` from 0 to 2**63 - 1; above it is `422`. `GET /jobs` and `GET /jobs/{id}/deliveries` answer `422` "invalid cursor" for a cursor whose time does not fit a finite float (an overflowing integer, `NaN`, `Infinity`), instead of a `500`.
- `POST /webhooks/openai`: an event for a response id that no turn has (yet) is answered `{"status": "ignored"}` and its `webhook-id` is not kept, so a repeat of the same delivery is handled again, for example once the create that returns the id has been recorded. Events that matched a turn, a finished one included, and other event types are still kept, and their repeats stay `duplicate`.
- Tool declarations: the URL and known-format rules (see Security) refuse some declarations that 1.2 accepted, for example a URL with an unhyphenated 32-character hex id or a base64 value, and a description that quotes an example key.
- Billing classification: a response that names a vendor tier other than the one the broker tier is priced at is unconfirmed on every tier, OpenAI `soonest` and Google `standard` included; it is not repriced. On a tier without a discount a response that names no tier is confirmed, and OpenAI `soonest` also at `default`. Google documents no value for Standard, so any named tier there is unconfirmed. A discounted tier whose response names no tier is unconfirmed.
- OpenAI failed or cancelled responses and Google cancelled interactions with usage get `usage_basis` `undocumented` and are unconfirmed, because the vendors do not document their billing.
- A Google failed interaction is unbilled only when the response names the Deferred tier and has no model output or function call steps (the rule is on the Deferred page only); other Google failures are unconfirmed (`undocumented` with usage, `uncounted` without).
- A usage object without the input or output count (Google `total_input_tokens` or `total_output_tokens`, OpenAI `input_tokens` or `output_tokens`) is unknown, not a known 0: the turn has no usage, `usage_basis` `uncounted`, cost `null` with note "token count unknown", and it is unconfirmed. A Google resume after such a turn uses the previous turn's `max_output_tokens` as the bound ("send at least N+1").
- Every finished turn is ledgered exactly once, whatever the provider or the path that ended it, and job detail shows `billing` and `cost` for every finished turn. A finished turn without usage is an unbilled turn when the vendor documents the outcome as not billed and otherwise an unconfirmed turn of unknown amount, with `usage_basis` `uncounted` when nothing else was recorded (a terminal response without a usage object, a create whose outcome is unknown, an interrupted create, a create lost to a stop, polling given up).
- A create the vendor refused with a definite `4xx` (it started nothing), on `POST /jobs` or `/continue`, is an unbilled turn: `billing` `unbilled`, cost 0, counted in `unbilled_turns`. A failure with an unknown outcome stays unconfirmed.
- An unbilled turn shows `cost` with standard, tier and savings `0.000000`, `savings_pct` `null` and note "not billed: the vendor documents this outcome as not billed". The `/savings` note names the rule and the unconfirmed categories.
- A failed Google interaction without a usage object is counted once: under `unbilled_turns` when its response names the Deferred tier and it has no model output or function call steps, otherwise under `unconfirmed_turns` without money.
- Oversized fetch answers are counted per turn. After 5 answers in a row over `BROKER_VENDOR_MAX_RESPONSE_BYTES` the broker stops polling the turn; the job keeps its state, and its `last_error` and the turn's `error` read "BROKER_VENDOR_MAX_RESPONSE_BYTES=<limit>: polling stopped after 5 oversized fetch answers in a row for vendor id <id>; the vendor still holds the turn; set BROKER_VENDOR_MAX_RESPONSE_BYTES above <limit> and restart the broker to read it; ...". Before that the job shows "... oversized fetch <n> of 5 for vendor id <id>, still polling; ...", and an answer that fits resets the count. Oversized answers never count towards `BROKER_POLL_MAX_FETCH_FAILURES`. To read a stopped turn, raise `BROKER_VENDOR_MAX_RESPONSE_BYTES` above the limit named in the job error and restart: the turn is fetched at once. A restart with the same or a lower limit leaves it stopped and logs a warning. An inbound OpenAI event for a stopped turn triggers one fetch.
- An oversized create answer keeps its vendor id when it is a complete top-level `id` string anywhere in the first 64 KiB of the decoded answer; the turn is then `queued` with that id and polled. Without content coding, a declared `Content-Length` over the limit is refused after the first 64 KiB.
- `GET /jobs/{id}`, and every response that returns the job view, holds at most the latest 20 turns and the latest 20 webhook deliveries, oldest first. `turn_count` and `webhook.delivery_count` give the totals; the new paged endpoints return the rest.
- `/savings` `totals` counts confirmed usage only. Turns whose usage is not confirmed are listed in the new top-level `unconfirmed` list with their money apart, as a partial sum of estimates.
- Tiers without a vendor completion target (OpenAI `soonest`, Google `standard`) are best effort: `worst_case_finish` is `null` for their jobs, the `decision` says best effort, and their turns are never flagged `overdue` nor counted in `/health` `poller.overdue`.
- `/health` serves `GET` and `HEAD` only (`405` with `Allow: GET, HEAD` otherwise); `/webhooks/openai` serves `POST` only (`405` with `Allow: POST`). `/jobs/` is `404` instead of a `307` to `/jobs`.
- `POST /webhooks/openai` answers a repeated `webhook-id` with `200 {"status": "duplicate"}` and schedules nothing; an event for a finished turn answers `{"status": "ignored"}` instead of `{"status": "scheduled"}`.
- A vendor create answer with a usable id but unreadable other fields gives `202` with the job and turn `queued` and the id kept, instead of `502` and a failed job.
- A Google resume checks `max_output_tokens` against the tokens the previous turn generated (output plus thinking tokens from its usage), not against the previous turn's maximum. An explicit value at or below that count gets `422` "send at least N".

- `POST /jobs/{id}/continue` refuses with `409` a continuation that would follow a turn whose create outcome is unknown (a create that timed out or failed without a definite refusal, a request that ended while the create was outstanding, a follow-up failed by the startup sweep), because the vendor may have accepted that create on the same predecessor and a second turn could bill twice: "turn N failed with an unknown create outcome: ... to continue anyway send accept_unknown_outcome true". A turn the vendor refused needs no field. The answer of the request that failed ends "to continue anyway, send after_turn N with accept_unknown_outcome true"; the stored notes record facts only.
- A continuation that names a turn that is not the latest, or whose latest turn is still `submitting`, gets its `409` at once instead of after waiting for the job's lock; the check runs again under the lock. A same-key replay still waits and answers with its turn.
- A finished turn's `cost` in job detail is the charge the savings ledger froze when the turn finished, so it no longer changes when the price table changes.
- A turn's `cost` shows `savings_usd` and `savings_pct` only for a confirmed turn (an unbilled turn shows `savings_usd` 0 and `savings_pct` `null`); they are `null` for an unconfirmed or running turn, whose cost is an estimate at the requested tier's prices, as `/savings` counts savings from confirmed turns only.
- Counting of vendor answers per turn, alike for a recorded fetch result and one dropped while a cancel or continue holds the job: a status that was read, or an oversized `2xx`, ends the run of failed fetches (a `2xx` that cannot be read or parsed counts as a failed fetch), and any answer other than a `404` ends the `404` run. A fetch or cancel that was never sent (no pool slot, no connection, a refused proxy tunnel) counts nowhere, so a network outage no longer fails live turns; the job's `last_error` says "not sent to the vendor, not counted; still polling". A cancel adds to no failure run: a `404` to it joins the `404` run, a `2xx` ends it, and a failed cancel (a `5xx`, a timeout, a broken connection) changes nothing. The oversize count, its limit and the stop are stored in the turn, so a failed cancel no longer erases a stop and a restart with a higher limit resumes the turn.
- A follow-up the broker could not send at all (for example a failed Google credential refresh) is recorded with "turn N was not sent to the vendor, so it started nothing" and the new `usage_basis` `not_sent`: billing `unbilled`, cost 0, note "not sent to the vendor, so not billed", counted in `unbilled_turns`. A continuation after it needs no `accept_unknown_outcome`. Vendor-documented unbilled outcomes keep `usage_basis` `unbilled` and their own note.
- A failed follow-up's `error` and the job's `last_error` record what happened and the vendor's answer, without an instruction; the failing request's answer ends with one instruction ("to continue, send after_turn N", or "to continue anyway, send after_turn N with accept_unknown_outcome true"). The `409` to a replayed `/continue` key describes the replayed turn as it ended and gives exactly one instruction, for the job as it is now.
- A token count is valid only as an integer from 0 to 10^12; any other value (negative, larger, fractional, boolean or text) makes the turn's usage unknown (`uncounted`), and the vendor id and the outcome are kept.
- The Google Deferred failure rules (`unbilled` without steps, `partial` with steps) apply only when the response names the Deferred tier; any other failure or cancel is `undocumented` with usage and `uncounted` without.
- Each byte of a webhook URL path or endpoint prefix has one accepted spelling: letters, digits and `- . _ ~ ! $ & ' ( ) * + , ; = : @` literally, every other byte percent-encoded (hex digits in either case); `%2F`, `%5C`, a `%` without two hex digits and `//` are refused. Such a prefix stops startup and such a `webhook_url` gets `422`.
- A database at schema version 10 opens only when every table, column, index, trigger and view is exactly that of this release (SQLite's `sqlite_stat1` to `sqlite_stat4` from `ANALYZE` are exempt); a symbolic link is followed and the database is checked where it lives, its `-wal` file included.
- Vendor calls wait at most 10 s for a free connection in the pool, so a create whose three attempts all found no connection ends as not sent within about 93 s, before the 150 s create limit. A create cancelled while the Google credentials are fetched or refreshed is recorded as not sent; one cancelled while httpx waits for a free connection stays an unknown outcome (the key stays bound, a follow-up needs `accept_unknown_outcome`). The job note "not sent to the vendor, not counted; still polling" clears on the next status read.
- A `2xx` vendor answer nested deeper than 128 levels is handled as not JSON on every Python version (a failed fetch; for a create, an unknown outcome unless its start names a complete vendor id).
- `examples/submit_batch.py` exits with status 1 when its wait ends with jobs still active and with status 2 on an invalid `--timeout`, and refuses redirects, because every request carries the token.
- Only a `2xx` answer is a vendor answer: any other status, a redirect included, is final once its headers arrive, and its diagnostic body (read within 64 KiB and 32 nesting levels) is optional, so a body that times out or cannot be parsed keeps the status. A create answer that cannot be read to its end keeps a complete top-level vendor id from its decoded start, and the turn is queued and polled.
- A vendor call that failed before its request was written (`PoolTimeout`, `ConnectError`, `ConnectTimeout`, a refused proxy tunnel) is recorded as not sent; a create series is not sent only when every attempt was, and a `429` before it is reported. A first create that was never sent releases its `Idempotency-Key`.
- A create cancelled, or ending at its 150 s limit, while the broker waited to retry after a `429` or an unsent attempt started nothing: it is recorded at zero cost as refused or `not_sent`, a first create's key is released, and a continuation after it needs no `accept_unknown_outcome`. A request cancelled after the create answer named the turn keeps the turn under that id, queued and polled.
- Every integer setting is at most 9223372036854775807. Usage counts that contradict each other (cached plus cache-write tokens above input, reasoning above output, an OpenAI TTL breakdown that disagrees with `cache_write_tokens`) make the usage unknown; an empty TTL breakdown counts as a missing one.
- The turns table enforces that a turn is ledgered exactly when it holds the ledger's charge. A turn whose stored charge is missing or inconsistent shows `billing`, cost and `cost_basis` `null` with the note "ledger charge missing: this turn's stored record is inconsistent; reconcile the database", and it is not priced again by the view. A job whose turn violates the turns `CHECK` is not purged.
- A blank `BROKER_DB_PATH` stops startup with a configuration error instead of a traceback at the first database access, and every decimal setting refuses `inf`, `Infinity` and `nan`.

### Added

- Environment variables `BROKER_WEBHOOK_ENDPOINTS`, `BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS` (default 5, greater than 0 to 60), `BROKER_WEBHOOK_DNS_CONCURRENCY` (8, 1 to 64), `BROKER_BODY_READ_TIMEOUT_SECONDS` (30, greater than 0 to 600), `BROKER_TRUSTED_HOSTS` (unset) and `BROKER_VENDOR_MAX_RESPONSE_BYTES` (16777216, 65536 to 268435456).
- `GET /jobs/{id}/turns?after_seq=&limit=` and `GET /jobs/{id}/deliveries?cursor=&limit=` (limit 1 to 50, default 20).
- Optional `Idempotency-Key` on `/continue`, unique per job: a repeat with the same key and body answers `200` with the current job view and the reserved turn (`continuation`), and makes no vendor call.
- Turn fields `vendor_tier`, `refusal`, `usage_basis`, `billing` and `cost_basis`. `usage_basis` is `final`, `interim`, `partial`, `unbilled`, `not_sent`, `undocumented` or `uncounted`. `billing` is `confirmed`, `unconfirmed` or `unbilled`. `cost_basis` is `ledger` (the cost the savings ledger froze when the turn finished), `estimate` (priced from the current table, for a running turn) or `null`. A priced unconfirmed turn's cost carries the note "estimate at the requested tier's prices; the vendor has not confirmed this amount".
- `accept_unknown_outcome` on the `/continue` body (boolean, default `false`; see Changed).
- `continuation` on every `202` and every `200` replay of `/continue`: `{"seq": N, "state": "<turn state>", "turn": {...}}`, the turn this request reserved in the job detail's turn shape, read by its id, also after later turns or once it is no longer among the latest 20 in job detail. The rest of the body is the current job view.
- `webhook.endpoint` in job detail: the registered prefix the job's deliveries are signed under.
- `/savings` `unconfirmed` entries with `unconfirmed_turns`, `unknown_amount_turns` (the unconfirmed turns whose amount is unknown: no token counts, or no price), `unbilled_turns`, `partial_estimate_standard_usd` and `partial_estimate_requested_tier_usd`. The two money fields are a partial sum of estimates at standard and requested-tier prices over the turns of known amount: not savings, and no bound in either direction.
- Inbound poll requests are stored with the turn (`turns.poll_requested_at`) until a fetch that started after the request is recorded, so a cancel that ends after the event keeps the immediate fetch and a restart polls the turn first.
- `HEAD /health`.
- Price file keys `long_context_cache_write_30m_usd_per_mtok` and `long_context_cache_write_12h_usd_per_mtok`.
- Verified inbound `webhook-id` values are kept for 660 s (at most 10,000), so a vendor retry or a replay schedules nothing.

### Fixed

- Two overlapping `/continue` calls could start two billed vendor turns.
- A continuation sent after a turn that failed with an unknown create outcome could start a second billed vendor turn on the same predecessor without the caller knowing; it now needs `accept_unknown_outcome` (see Changed).
- An answer over `BROKER_VENDOR_MAX_RESPONSE_BYTES`, an accepted cancel and a status read while a cancel or continue held the job did not end a run of vendor `404` answers, so a turn could fail at `BROKER_POLL_MAX_NOT_FOUND` although the vendor had answered in between.
- A second inbound OpenAI event for a turn could push its next poll back, and an event-requested turn could lose its place in the poll order; a turn now keeps the time of its first open event, and an event never delays a poll.
- Input after the end of a gzip stream was read without a bound; it is now refused as a malformed vendor answer, and compressed answers are also bounded by their raw size (the limit plus an eighth plus 128 KiB).
- A truncated gzip or deflate answer (no trailer) was accepted; it is now refused. A raw deflate answer split into 1-byte chunks is now decoded.
- Adding a more specific webhook endpoint could let a queued delivery of an existing job go to the delegated path signed with the parent's keys; such deliveries now fail without being signed or sent.
- A Google cancelled interaction with usage counted as confirmed savings, and a Google failure outside the Deferred tier counted as unbilled.
- The unconfirmed `/savings` money was labelled a lower bound, which it is not.
- A gzip answer made of many empty members could hold the event loop for more than a second per fetch; a gzip answer may now have at most 16 members, and more is refused as a malformed vendor answer. Bytes after the last member, trailing zero padding included, are refused the same way.
- A create answer refused as malformed (cut short, bytes after the end, too many members) lost the vendor id although its decoded start named it, so a turn the vendor accepted was recorded as failed with an unknown outcome. Like an oversized create answer, it now keeps the id, stays `queued` and is polled; when zlib finds the data corrupt, no id is taken.
- A `404` answer to a cancel, a status read by a cancel and a fetch result dropped while a cancel or continue held the job did not follow the same counting as a recorded fetch, so a run of `404` answers or failed calls could be ended or extended by answers that were not counted alike.
- A reminder for a turn whose fetch was in flight could keep the only poll worker busy with one job; it is now due from its own time once the fetch is recorded, and other due turns are not held back.
- Polling of a turn could stop on oversized answers that were not consecutive; it now stops only after 5 oversized answers in a row.
- A follow-up that was never sent needed `accept_unknown_outcome`, and was counted as possibly billed.
- The advice in the `409` to a replayed `/continue` key followed the replayed turn instead of the current job.
- A compressed vendor answer could be judged differently depending on how it was split into reads; the outcome now depends on its bytes only, and the decoded body is kept in one bounded buffer.
- A webhook path that percent-encoded a character with a literal form had two spellings, so a prefix match could differ from the path the receiver serves.
- A version-10 database of another shape, or one reached through a symbolic link whose `-wal` file sat next to the target, could pass the startup check.
- Failed cancels (a `5xx`, a timeout) counted as failed fetches and could fail a live turn; a network outage could fail live turns through unsent fetches.
- An oversized answer did not end a run of failed fetches, and a failed cancel could erase an oversize stop.
- A continuation's cost grew with the number of refused attempts before it; the lookup of unknown outcomes is now indexed (`create_outcome`).
- Stored follow-up errors carried an instruction that later attempts could make wrong; a replay now gives one instruction for the current job.
- A create that the request's cancellation or the create limit ended after the vendor's answer had named the turn lost that vendor id.
- A create cancelled while the broker waited to retry it after a `429` or an unsent attempt was recorded as an unknown outcome.
- A diagnostic body that timed out or could not be parsed could change how a vendor status counted.
- A webhook path byte could have more than one spelling (an encoded byte with a literal form, a literal byte that should be encoded, a stray `%`, `//`).
- A version-10 database with an extra trigger or view could pass the startup check.
- The stored flag that marks rewritten tool declarations could be empty and was then read as not marked; the column is now `NOT NULL`, and an empty value counts as marked.
- The built-in price table had only short-context rates for `gpt-6.2-astra`, `gpt-6.2-sol`, `gpt-6.1-terra` and `gpt-6-luna`. They now use their long-context rates above 272,000 input tokens, for all token classes of the request, in estimates, `auto` decisions and the ledger. The `gpt-6.1-terra` and `gpt-6-luna` 12 h cache-write rates (2.50 and 0.25) are added.
- A long-context rate of `"0"` fell back to the base rate; now only `null` or a missing rate does.
- The ledger counted a turn as billed at the requested tier whatever the vendor reported. The OpenAI adapter now keeps the returned `service_tier`, usage from a nonterminal response or before a local polling failure is not confirmed, and a Google failure without model steps counts as unbilled. The ledger, the job view and the turn view use one billing classification (see Changed).
- A `/continue` or `POST /jobs` request cancelled while the vendor create was outstanding left its turn in `submitting` until the next restart, and for a follow-up the job's lock was released with it, so the next continue could call the vendor again on the same predecessor.
- A cursor holding a very large number gave `500` on `GET /jobs` and `GET /jobs/{id}/deliveries`.
- An inbound OpenAI poll request lived in process memory only, so a restart before the next scan, or a cancel that ended after the event and rescheduled the turn, could drop it.
- A tier without a completion target was planned as zero hours, so `worst_case_finish` equalled the submission time.
- `job.failed` was not sent for a job whose initial create failed, nor for a job failed by the startup sweep. It is now written once, in the transaction that fails the job.
- A vendor id from a create answer that did not parse was lost, so a possibly billed turn was never polled.
- A failed follow-up left the job's old `updated_at`, so the next retention sweep could delete the fresh record. A busy or interrupted WAL checkpoint after a purge was not retried; a pending checkpoint is now recorded and retried at every start, every 30 s while the broker runs (also with retention off) and by every retention sweep, with a warning while another connection blocks it.
- An inbound OpenAI event for a job held by a cancel waited up to 30 seconds for the job's lock; it is now answered at once and the poll is requested without the lock.
- A Google resume after a turn that used the cap but generated fewer tokens was refused with `409`.
- A completed OpenAI refusal lost its explanation; it is kept in the turn's `refusal`.
- `GET /jobs` read every job's tools and other large columns; it now reads only the summary columns. A tool declaration nested a few hundred levels deep could be stored and started but never read again.
- The live tests passed on an incomplete turn; they now require a completed turn whose answer, stripped, in lower case and without trailing punctuation, is exactly "ok", the expected vendor tier and priced usage.

### Removed

- Schema migrations and every code path that only served pre-release databases: the startup sweep of stored tool credentials, the binding of stored jobs to webhook registrations at first start, the ledger backfill, the `legacy` billing class and `recorded_decision` in job detail.

## [1.2.0] - not published

### Added

- Operator price file, `BROKER_PRICE_FILE`: a JSON file that adds or overrides model prices (all dated periods of a listed model are replaced), adds models to the `2h`, `8h` and `deferred` model lists (`tier_models`), and limits the models each provider accepts at `POST /jobs` (`allowed_models`). Validated strictly at startup together with the built-in `prices.json`; an invalid file stops the broker and the error names the place and the rule, never a price value. Operator entries for a model must cover every period its built-in entries covered. Tier discounts stay in `prices.json`. Example in `examples/prices.operator.example.json`.
- Retention, off by default: `BROKER_RETENTION_DAYS`, `BROKER_PURGE_INTERVAL_SECONDS` (3600) and `BROKER_PURGE_BATCH` (500, at most 2000). A background purge deletes finished jobs past retention with their turns and webhook records, oldest first within each final state, one transaction per batch, using the `(state, updated_at)` index without a sort. Jobs that are not finished, jobs with a pending delivery, a follow-up in flight or a continue or cancel running, are never purged. The minimum retention is the webhook maximum age plus one day.
- Savings ledger: one row per UTC day, provider, tier and model, written in the same transaction as the turn update that makes a turn billed. Existing billed turns are added on the first start (schema version 4).
- `GET /health` reports poller progress without a token: `last_scan_age_seconds`, `in_flight`, `due`, `overdue`, `oldest_overdue_seconds` and `webhook_queue`. Counts and ages only, from a snapshot at most 5 seconds old.
- `BROKER_POLL_FETCH_TIMEOUT_SECONDS` (default 90, at most 3600): the total limit of one vendor fetch, formerly fixed.
- `/savings` shows `counted_from` and `operator_price_version`.

### Changed

- The poller schedules each turn on its own: one fetch task per due turn, oldest due first, up to `BROKER_POLL_CONCURRENCY` at once, without waiting for running fetches. One slow vendor answer no longer delays other jobs. The per-job lock, the backoff clamp, the fetch failure limits and the startup repair are unchanged; shutdown cancels and awaits fetches in flight.
- `/savings` is computed from the ledger. Costs are frozen at the price in force when each turn finished, and `since` counts whole UTC days (the day that contains `since` and later). A job counts in `jobs` on the day of its first billed turn.
- `GET /health` returns `503` also when a count query fails or the poll dispatcher has not completed a scan for longer than max(60 s, 10 x `BROKER_POLL_SCAN_SECONDS`).
- SQLite runs with `secure_delete` on, and a purge that deleted jobs checkpoints and truncates the write-ahead log, so deleted rows are overwritten in the database file and do not remain in the `-wal` file.
- `BROKER_POLL_CONCURRENCY` is bounded to 256.
- `/continue` on a job that a purge removed gives `404` instead of `500`.

## [1.1.0] - not published

### Added

- `GET /jobs`: jobs newest first with filters `state` (repeated or comma list), `provider`, `created_after` (inclusive), `created_before` (exclusive), `limit` (default 50, at most 200) and an opaque `cursor`; invalid values get `422`.
- `GET /openapi.json`, behind the bearer token.
- `tools` (at most 128, vendor format) and `vendor_options` (allowlisted per provider) on `POST /jobs`. Both are refused with `provider: auto`, fixed per job, and sent again on every turn, the Google resume included.
- `deadline_missed` on `GET /jobs/{id}`, on `GET /jobs` items and in the webhook `summary`; `tools` and `vendor_options` on `GET /jobs/{id}`; `metadata` in the webhook `summary`.
- `BROKER_POLL_MAX_FETCH_FAILURES` (default 200): after that many consecutive failed fetches the turn and job fail with the count and the last sanitised error, and `job.failed` fires.
- Startup reconciliation: an active job whose newest vendor turn already finished takes that turn's state and its webhook is queued.
- Schema version 3: `tools` and `vendor_options` columns on jobs, and indexes for `GET /jobs`, job deliveries and `/savings`.

### Changed

- `max_output_tokens` above `BROKER_MAX_OUTPUT_TOKENS` on submit or continue gets `422` instead of being capped silently.
- A vendor `429` on create that remains after the retries is returned as `429` instead of `502`.
- `/continue` stores the new turn as `submitting` before the vendor call; the job keeps its state. A vendor refusal fails only that turn, the job stays continuable, and the next continue chains on the last turn the vendor accepted.
- The stale-submit sweep runs only at startup and fails every row still in `submitting`, whatever its age. A follow-up turn left in `submitting` fails while its job keeps its state, with `last_error` explaining why.
- Each poll outcome, and each group of writes on submit, continue and cancel, is one SQLite transaction.
- `/savings` reads its turns in one query and prices them in a worker thread.
- Under uvicorn the `uvicorn` and `uvicorn.access` logs are JSON lines with redaction.
- `httpx` bounded to `<0.30` and `httpcore` to `<1.1`, because the SSRF network backend relies on their internals.
- Dockerfile base images (`python:3.12-slim`, Python 3.12.16 on Debian trixie) and the uv image pinned by digest; CI actions pinned by commit SHA (`actions/checkout` v7.0.1, `astral-sh/setup-uv` v10.4.0). Digests and SHAs read on 2026-11-29.

### Fixed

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

### Security

- Link-local targets stay refused even with `BROKER_WEBHOOK_ALLOW_PRIVATE=true`, because that range holds the cloud instance metadata service: `169.254.0.0/16`, `fe80::/10`, link-local IPv4 inside IPv4-mapped, IPv4-compatible, IPv4-translated, NAT64, 6to4 and Teredo addresses, and the NAT64 local-use range. The metadata addresses `fd00:ec2::254`, `100.100.100.200` and `168.63.129.16` are refused in every mode. Checked at submit and at connect.
- The broker refuses to start if the webhook connection pool would not use the SSRF vetting backend.
- `BROKER_WEBHOOK_SECRET` and `OPENAI_WEBHOOK_SECRET` with a `whsec_` value that is not valid base64 or holds no bytes stop startup with an error that names the variable, never the value.
- Configuration errors never echo rejected values.
- `BROKER_WEBHOOK_ALLOWED_PORTS` accepts only ports 1 to 65535, `BROKER_LOG_LEVEL` only known level names, and a `whsec_` secret only strict base64.

## [1.0.0] - not published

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
