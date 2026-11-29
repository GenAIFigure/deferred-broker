# Changelog

## 1.3.0 (unreleased)

Read "Upgrading from 1.2" at the end of this section before you deploy: the webhook configuration, the `/continue` body and the database schema change, and the schema change is one-way.

Security

- Outbound webhooks are signed per endpoint, as Standard Webhooks requires. `BROKER_WEBHOOK_ENDPOINTS` registers each receiver as a URL prefix with its own `whsec_` keys (1 to 4 per endpoint, 24 to 64 bytes each, at most 64 endpoints, no key listed twice). Every listed key signs each delivery, so a key can be rotated without downtime. One receiver can no longer forge deliveries that another accepts.
- Each job records the registration its `webhook_url` matched at submit (`webhook.endpoint` in job detail, the registered prefix), and every delivery of the job is signed with that registration's keys as configured when the delivery is sent. Signing never moves to another registration: when the recorded one is removed, the job's deliveries fail with "the webhook endpoint this job was submitted under is no longer registered in BROKER_WEBHOOK_ENDPOINTS; not sent", without being signed or sent and without a retry, even when a broader prefix still covers the URL; a more specific prefix added later does not take over existing jobs either. A prefix that is only respelled (host case, default port, trailing slash) is still the same registration.
- Tool declarations that carry credentials are refused with `422` at `POST /jobs`: credential-named fields (`authorization`, `headers`, `key`, `token`, `api_key`, names ending in `token`, `secret`, `password`, `apikey`, `accesskey`, `subscriptionkey` and similar), URLs with userinfo or a credential query or fragment parameter (`key`, `sig`, `jwt`, `X-Goog-Signature`, `X-Amz-Signature`, names ending in `signature` and similar), any string value that is such a URL, and `Bearer ...` values. The message names paths such as `tools[0].authorization`, never a value. Function schemas (`parameters`, `input_schema`, `parametersJsonSchema` and other spellings) are not inspected. Job detail never returns such fields, also for jobs stored by earlier versions, and the startup sweep after schema migration 7 removes them from the database.
- Tool declarations are also refused when a configuration string holds a well-known credential format, in any field and in prose too (a `description` that quotes an example key is refused): `sk-` API keys, Stripe, `whsec_`, GitHub, GitLab, Slack, AWS access key ids, Google API keys and OAuth tokens, Hugging Face, npm, PyPI, Shopify, SendGrid, and JWTs. Inside a tool URL, each path segment, query value and fragment value is percent-decoded first (`+` stays `+`) and refused when it holds such a format or a JWT, or an opaque run of 32 or more base64, base64url or hex characters that looks random. Hyphenated UUIDs, dates, version strings, slugs, CamelCase names and a whole path segment that is a lowercase SHA-1 or SHA-256 digest (40 or 64 hex digits, optionally `sha1:` or `sha256:`, or `sha512:` with 128) are accepted. Still refused although not credentials: a 32-character hex id or MD5 without hyphens (use the hyphenated UUID form), an uppercase hex digest, a hex digest as a query or fragment value, an IPFS CID, and any base64 value. A `data:` URL (an inline image) is content, not an address: no URL rule applies to it, only the known formats. Measured on seeded random samples (4,000 per shape): 0.17 percent of 44,000 random keys missed (standard base64 of 32 characters 0.17 percent, of 64 none; lowercase and uppercase base36 0.6 and 0.9 percent), and 0.21 percent of 32,000 names and slugs wrongly refused. The startup sweep of stored rows applies only the precise rules (names, userinfo, credential-named parameters, known formats, JWTs, `Bearer` values), never the opaque-run rule.
- Webhook URLs and endpoint prefixes with dot segments (also `%2e%2e`), a percent-encoded slash or backslash (`%2F`, `%5C`, any case) in the path, or a literal backslash anywhere get `422` at submit and stop startup in the registry. Such a URL never matches an endpoint.
- IPv6 site-local addresses (`fec0::/10`) are refused as webhook targets, as literals, in DNS answers and at connect. `BROKER_WEBHOOK_ALLOW_PRIVATE=true` lifts this like other private space.
- Webhook deliveries never store or send cookies, so a cookie set by one receiver cannot reach a later callback.
- A request body must arrive within `BROKER_BODY_READ_TIMEOUT_SECONDS` (default 30) or the broker answers `408` and drops what it buffered. `GET` and `HEAD /health` never read a body; other methods on `/health` and `/webhooks/openai` get `405` before any read.
- The submit-time DNS lookup of a webhook host has a total deadline (`BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS`, default 5) and a cap on lookups in flight (`BROKER_WEBHOOK_DNS_CONCURRENCY`, default 8). A lookup past the deadline and a full set of lookup slots both answer `503` with `Retry-After: 5`.
- Optional Host allowlist, `BROKER_TRUSTED_HOSTS`: another Host gets `400` before auth, except on `GET` and `HEAD /health`. Trailing-slash redirects are off, so no `Location` header is built from the Host.
- The container image starts uvicorn with `--limit-concurrency 256` and `--timeout-keep-alive 5`: at 256 open connections or requests in progress, uvicorn answers further requests with `503` without running the app.
- Vendor answers are read up to `BROKER_VENDOR_MAX_RESPONSE_BYTES` (default 16 MiB) after content decoding and are not buffered or parsed beyond it. The broker sends `Accept-Encoding: gzip, deflate` and decodes gzip and deflate itself in bounded steps, so the limit holds during decoding: a compressed answer is refused once its decoded size passes the limit, with at most about twice the limit in memory. Any other content coding (br, zstd, compress), stacked codings and corrupt compressed data are refused: a failed fetch or cancel, an unknown outcome for a create. Tool declarations are bounded to 64 nesting levels each and 262,144 bytes in total, `vendor_options` to 64 levels.
- Erased content (a purge, the startup sweep of stored tool credentials) leaves the database files only when a WAL checkpoint succeeds. A pending checkpoint is now tried at every start and every 30 s while the broker runs, whether or not `BROKER_RETENTION_DAYS` is set, until `wal_checkpoint(TRUNCATE)` succeeds.
- A delivery older than `BROKER_WEBHOOK_MAX_AGE_SECONDS` is failed before it is signed or sent, also after downtime.
- An inbound `webhook-timestamp` must be 1 to 12 ASCII digits; anything else gets the ordinary `400` instead of a `500`.
- Reproducible builds: the build backend is pinned (`hatchling==1.33.0`) with its build dependencies in `[tool.uv] build-constraint-dependencies` and recorded in `uv.lock`, `editables==0.6` included (hatchling's editable hook asks for it during `uv sync`). CI pins uv 0.13.0 with a required checksum and runs every step with `--locked`; the image build uses `uv sync --locked`. A CI step installs the constraint set and fails when any requirement of the pinned backend, its hooks included, is not pinned there.
- Startup errors quote an endpoint prefix as scheme, host, port and path only, never its userinfo or query.

Changed (breaking)

- `BROKER_WEBHOOK_SECRET` is refused: when it is set, startup fails with a message that names `BROKER_WEBHOOK_ENDPOINTS`. A `webhook_url` needs a registered endpoint: without a registry it gets `422` naming `BROKER_WEBHOOK_ENDPOINTS`, and a URL that matches no endpoint gets `422` without a DNS lookup. Endpoint keys must be `whsec_` values; raw secrets are not accepted there.
- `POST /jobs/{id}/continue` requires `after_turn`, the `seq` of the job's latest turn as the caller last saw it, in any state. Missing or below 1 gets `422`; a value that is not the latest turn gets `409`, so a second concurrent continue gets `409` and one decision of the caller starts one vendor turn.
- `POST /jobs/{id}/continue` answers `409` while the job's latest turn is still `submitting` ("turn N is still submitting: the broker has no outcome for its vendor create yet, ... read the job again later"), because the vendor may have accepted that create and a turn after it could bill twice. A replay of a key whose turn is still `submitting` gets the same `409` with "nothing was sent again".
- A `/continue` request that ends while the vendor create is outstanding (the client went away, the server is stopping) records an unknown outcome before the cancellation completes: the follow-up turn is stored `failed` with "the outcome of turn N is unknown: ... to continue anyway send after_turn N; the request was cancelled before the vendor answered the create", the job keeps its state and its `last_error` gets the same text. On `POST /jobs` the job and its turn fail with "the request was cancelled before the vendor answered the create; outcome unknown, check the vendor console", `job.failed` is queued and the `Idempotency-Key` stays bound. A hard stop is still handled by the startup sweep.
- A failed follow-up stays the job's latest turn. To continue after it, send `after_turn` with that failed turn's `seq`; the vendor call still chains on the last turn the vendor accepted.
- `GET /jobs/{id}/turns` takes `after_seq` from 0 to 2**63 - 1; above it is `422`. `GET /jobs` and `GET /jobs/{id}/deliveries` answer `422` "invalid cursor" for a cursor whose time does not fit a finite float (an overflowing integer, `NaN`, `Infinity`), instead of a `500`.
- `POST /webhooks/openai`: an event for a response id that no turn has (yet) is answered `{"status": "ignored"}` and its `webhook-id` is not kept, so a repeat of the same delivery is handled again, for example once the create that returns the id has been recorded. Events that matched a turn, a finished one included, and other event types are still kept, and their repeats stay `duplicate`.
- Tool declarations: the URL and known-format rules (see Security) refuse some declarations that 1.2 accepted, for example a URL with an unhyphenated 32-character hex id or a base64 value, and a description that quotes an example key.
- Billing classification: a response that names a vendor tier other than the one the broker tier is priced at is unconfirmed on every tier, OpenAI `soonest` and Google `standard` included; it is not repriced. On a tier without a discount a response that names no tier is confirmed, and OpenAI `soonest` also at `default`. Google documents no value for Standard, so any named tier there is unconfirmed. A discounted tier whose response names no tier is unconfirmed.
- OpenAI failed or cancelled responses with usage get `usage_basis` `undocumented` and are unconfirmed, because the vendor does not document their billing.
- A usage object without the input or output count (Google `total_input_tokens` or `total_output_tokens`, OpenAI `input_tokens` or `output_tokens`) is unknown, not a known 0: the turn has no usage, `usage_basis` `uncounted`, cost `null` with note "token count unknown", and it is unconfirmed. A Google resume after such a turn uses the previous turn's `max_output_tokens` as the bound ("send at least N+1").
- Every finished turn is ledgered exactly once, whatever the provider or the path that ended it, and job detail shows `billing` and `cost` for every finished turn. A finished turn without usage is an unbilled turn when the vendor documents the outcome as not billed and otherwise an unconfirmed turn of unknown amount, with `usage_basis` `uncounted` when nothing else was recorded (a terminal response without a usage object, a create whose outcome is unknown, an interrupted create, a create lost to a stop, polling given up).
- A create the vendor refused with a definite `4xx` (it started nothing), on `POST /jobs` or `/continue`, is an unbilled turn: `billing` `unbilled`, cost 0, counted in `unbilled_turns`. A failure with an unknown outcome stays unconfirmed.
- An unbilled turn shows `cost` with standard, tier and savings `0.000000`, `savings_pct` `null` and note "not billed: the vendor documents this outcome as not billed". The `/savings` note names the rule and the unconfirmed categories.
- A failed Google interaction without a usage object is counted once: under `unbilled_turns` without model output or function call steps, otherwise under `unconfirmed_turns` without money.
- Oversized fetch answers are counted per turn. After 5 answers in a row over `BROKER_VENDOR_MAX_RESPONSE_BYTES` the broker stops polling the turn; the job keeps its state, and its `last_error` and the turn's `error` read "BROKER_VENDOR_MAX_RESPONSE_BYTES=<limit>: polling stopped after 5 oversized fetch answers in a row for vendor id <id>; the vendor still holds the turn; set BROKER_VENDOR_MAX_RESPONSE_BYTES above <limit> and restart the broker to read it; ...". Before that the job shows "... oversized fetch <n> of 5 for vendor id <id>, still polling; ...", and an answer that fits resets the count. Oversized answers never count towards `BROKER_POLL_MAX_FETCH_FAILURES`. To read a stopped turn, raise `BROKER_VENDOR_MAX_RESPONSE_BYTES` above the limit named in the job error and restart: the turn is fetched at once. A restart with the same or a lower limit leaves it stopped and logs a warning. An inbound OpenAI event for a stopped turn triggers one fetch.
- An oversized create answer keeps its vendor id when it is a complete top-level `id` string anywhere in the first 64 KiB of the decoded answer; the turn is then `queued` with that id and polled. Without content coding, a declared `Content-Length` over the limit is refused after the first 64 KiB.
- Job detail of a best-effort job never says "plans 0h": a 1.2 decision is shown in the 1.3 wording, an explicit best-effort choice gets the best-effort note, and the stored text is in the new `recorded_decision`. Stored rows are not changed.
- `GET /jobs/{id}`, and every response that returns the job view, holds at most the latest 20 turns and the latest 20 webhook deliveries, oldest first. `turn_count` and `webhook.delivery_count` give the totals; the new paged endpoints return the rest.
- `/savings` `totals` counts confirmed usage only, plus turns recorded before 1.3, counted as 1.2 counted them; pre-1.3 turns without usage are not counted, as in 1.2. Turns whose usage is not confirmed are listed in the new top-level `unconfirmed` list with their money apart.
- Tiers without a vendor completion target (OpenAI `soonest`, Google `standard`) are best effort: `worst_case_finish` is `null` for their jobs, 1.2 jobs included, the `decision` says best effort, and their turns are never flagged `overdue` nor counted in `/health` `poller.overdue`. A 1.2 overdue flag on such a running turn is cleared on its next poll.
- `/health` serves `GET` and `HEAD` only (`405` with `Allow: GET, HEAD` otherwise); `/webhooks/openai` serves `POST` only (`405` with `Allow: POST`). `/jobs/` is `404` instead of a `307` to `/jobs`.
- `POST /webhooks/openai` answers a repeated `webhook-id` with `200 {"status": "duplicate"}` and schedules nothing; an event for a finished turn answers `{"status": "ignored"}` instead of `{"status": "scheduled"}`.
- A vendor create answer with a usable id but unreadable other fields gives `202` with the job and turn `queued` and the id kept, instead of `502` and a failed job.
- A Google resume checks `max_output_tokens` against the tokens the previous turn generated (output plus thinking tokens from its usage), not against the previous turn's maximum. An explicit value at or below that count gets `422` "send at least N".

Added

- Environment variables `BROKER_WEBHOOK_ENDPOINTS`, `BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS` (default 5, greater than 0 to 60), `BROKER_WEBHOOK_DNS_CONCURRENCY` (8, 1 to 64), `BROKER_BODY_READ_TIMEOUT_SECONDS` (30, greater than 0 to 600), `BROKER_TRUSTED_HOSTS` (unset) and `BROKER_VENDOR_MAX_RESPONSE_BYTES` (16777216, 65536 to 268435456).
- `GET /jobs/{id}/turns?after_seq=&limit=` and `GET /jobs/{id}/deliveries?cursor=&limit=` (limit 1 to 50, default 20).
- Optional `Idempotency-Key` on `/continue`, unique per job: a repeat with the same key and body answers `200` with the current job view and the reserved turn (`continuation`), and makes no vendor call.
- Turn fields `vendor_tier`, `refusal`, `usage_basis` and `billing`. `usage_basis` is `final`, `interim`, `partial`, `unbilled`, `undocumented` or `uncounted`, and `null` for a turn finished before 1.3. `billing` is `confirmed`, `unconfirmed`, `unbilled` or `legacy`; a legacy turn without token counts shows note "not counted: finished before version 1.3 without token counts, as 1.2 left it".
- `continuation` on every `202` and every `200` replay of `/continue`: `{"seq": N, "state": "<turn state>", "turn": {...}}`, the turn this request reserved in the job detail's turn shape, read by its id, also after later turns or once it is no longer among the latest 20 in job detail. The rest of the body is the current job view.
- `webhook.endpoint` in job detail: the registered prefix the job's deliveries are signed under.
- `recorded_decision` in job detail: the decision as stored at submit when the view rewords it, `null` otherwise.
- `unknown_amount_turns` in each `/savings` `unconfirmed` entry: the unconfirmed turns whose amount is unknown (no token counts, or no price). The unconfirmed money sums the known amounts only, so it is a lower bound when that count is not zero.
- Inbound poll requests are stored with the turn (`turns.poll_requested_at`) until a fetch that started after the request is recorded, so a cancel that ends after the event keeps the immediate fetch and a restart polls the turn first.
- `HEAD /health`.
- Price file keys `long_context_cache_write_30m_usd_per_mtok` and `long_context_cache_write_12h_usd_per_mtok`.
- Verified inbound `webhook-id` values are kept for 660 s (at most 10,000), so a vendor retry or a replay schedules nothing.

Fixed

- Two overlapping `/continue` calls could start two billed vendor turns.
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

Upgrading from 1.2

- Back up the database before the first start of 1.3. The first start runs schema migrations 5 to 9 automatically (schema version 9), and they are one-way: there is no down-migration, so to return to 1.2, restore the backup. A plain copy of the main database file can miss committed rows that are still in the `-wal` file. Either stop the broker and copy the database file together with its `-wal` and `-shm` files if present, or take an online backup with SQLite's backup API, for example inside the container: `docker compose exec broker python -c "import sqlite3; s = sqlite3.connect('/data/broker.db'); d = sqlite3.connect('/data/broker-backup.db'); s.backup(d); d.close(); s.close()"` (adjust the path to `BROKER_DB_PATH`). Check the copy with `PRAGMA integrity_check` and check that its latest job and turn match the live database before you rely on it. See the README, Backup.
- Webhooks: unset `BROKER_WEBHOOK_SECRET` and set `BROKER_WEBHOOK_ENDPOINTS`, for example `{"https://hooks.example.com/broker": "whsec_..."}`. A `whsec_` secret of 24 to 64 bytes moves over as it is. A raw (non-`whsec_`) secret becomes `whsec_` plus the base64 of its UTF-8 bytes, which is the same HMAC key, so the receiver keeps verifying unchanged: `echo "whsec_$(printf '%s' "$OLD_SECRET" | openssl base64 -A)"`. A secret under 24 bytes must be rotated: generate a new key with `echo "whsec_$(openssl rand -base64 32)"` and give it to the receiver. Every receiver gets its own key; where several receivers shared the old secret, at most one of them keeps it.
- Webhook registrations of existing jobs: a 1.2 database does not record which receiver a job meant. At the first 1.3 start with `BROKER_WEBHOOK_ENDPOINTS` set, every stored job with a `webhook_url` is bound once to the registration whose prefix covers its URL in the registry of that start (the longest prefix), and from then on signing never moves (see Security). So register at that first start the same receivers that the 1.2 deployment used, with complete prefixes. Do not remove a nested registration in the same restart as the upgrade: its jobs would be bound to the broader prefix that still covers them and signed with that prefix's keys. A job whose URL no registration covers stays unbound. Each delivery attempted while no prefix covers it is given up for good, not sent and not retried; once a covering prefix is registered, the job is bound to it at the next start or delivery and later deliveries are sent.
- `/continue`: send `after_turn` with the `seq` of the latest turn from the job view (`turns[-1].seq`). Optionally send an `Idempotency-Key`, so a retry after a lost answer cannot start a second turn.
- Tools: a submit with credentials in a tool declaration now gets `422`. On the first start, after migration 7, the startup sweep rewrites tool declarations stored by earlier versions that hold credentials by the precise rules only (credential-named fields, userinfo, credential-named parameters, known formats, JWTs, `Bearer` values): credential fields are removed, and URL credentials, known formats and `Bearer` values become `REDACTED`. It never rewrites a row on the opaque-run URL rule alone, because that rule can be wrong and a rewrite is permanent. Job detail applies the full rules to what it shows, so it may show `REDACTED` in a URL that only the opaque rule flags, while the stored declaration is kept and resent unchanged on `/continue`. Declarations stored by 1.2 deeper than 64 levels are kept when they hold no credentials, and the job can be continued; job detail shows such a declaration as `{"type": ..., "omitted": "..."}`, and it is stored and sent unchanged. A stored declaration that this Python cannot parse (about 10,000 levels) is dropped. Copies outside the database files (backups, snapshots) still hold the old values, so rotate any credential that was ever sent in a tool declaration and treat older backups as holding it. A job whose declarations were rewritten or dropped cannot be continued (`409`); submit a new job.
- Job detail: clients that read every turn or delivery from `GET /jobs/{id}` must page with `GET /jobs/{id}/turns` and `GET /jobs/{id}/deliveries` once a job has more than 20. `turns[-1]` is still the latest turn.
- `/savings`: `totals` holds confirmed usage only; read the new `unconfirmed` list for turns kept out of the totals, and its `unknown_amount_turns` for turns whose amount is unknown. Ledger rows written by 1.2 keep their values. Turns that finished before 1.3 without usage stay out of `/savings`, as in 1.2: the startup backfill marks them ledgered without counting them, and job detail shows them as `billing` `legacy` with note "not counted: ...". A 1.2 turn that was still running at the upgrade and finishes under 1.3 follows the 1.3 rules.
- Clients of `/continue` can read the outcome of their own turn from `continuation` in every `202` and replay, instead of from `turns[-1]`.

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
