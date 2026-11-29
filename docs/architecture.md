# Architecture

deferred-broker is one Python process: a FastAPI app served by one uvicorn worker, with background tasks in the same event loop and one SQLite file. Each diagram below names the code it is drawn from; paths are relative to `src/deferred_broker/`. Function names are given instead of line numbers, because line numbers move.

## Components

```mermaid
flowchart LR
  client["API client"]
  receiver["Webhook receiver"]
  openai["OpenAI Responses API"]
  google["Google Interactions API"]
  oaievents["OpenAI webhook events"]

  subgraph broker["deferred-broker process (app.py create_app)"]
    guard["RequestGuard, TrustedHosts<br>guard.py"]
    api["Job API<br>api.py"]
    inbound["Inbound receiver<br>inbound.py"]
    tiers["Tier choice<br>tiers.py"]
    policy["Tool credential check<br>tool_policy.py"]
    pricing["PriceTable, charge<br>pricing.py, price_file.py"]
    poller["Poller, JobLocks<br>poller.py"]
    adapters["Provider adapters<br>providers/openai.py, google.py, fake.py<br>providers/http.py"]
    webhooks["WebhookQueue<br>webhooks.py"]
    ssrf["SSRF checks, vetted client<br>ssrf.py"]
    retention["Retention, Checkpointer<br>retention.py"]
    store[("Store: SQLite, schema 10<br>store.py")]
  end

  client --> guard --> api
  oaievents --> guard --> inbound
  api --> tiers
  api --> policy
  api --> adapters
  api --> store
  inbound --> poller
  poller --> adapters
  poller --> store
  adapters --> openai
  adapters --> google
  store --> pricing
  poller --> webhooks
  webhooks --> ssrf --> receiver
  retention --> store
```

- `app.py` `create_app` reads `Settings` (`config.py`), registers every secret for log redaction (`logging.py` `register_secrets`), loads the price table (`pricing.py` `PriceTable.load`) and checks the database read-only (`store.py` `check_database`) before the app exists. An unsupported database ends the start with one log line and exit status 1.
- The lifespan builds the `Store`, the provider adapters (`app.py` `build_providers`), the vetted webhook client (`ssrf.py` `vetted_client`), `WebhookQueue`, `Poller`, `Retention` and `Checkpointer`, then runs the startup steps in this order: `Poller.fail_stale_submits`, `Poller.reconcile`, `Poller.restore_poll_requests`, `Checkpointer.service`, `Poller.resume_oversize_stops`.
- Background tasks: `Poller.run`, `WebhookQueue.run`, `Checkpointer.run`, and `Retention.run` only when `BROKER_RETENTION_DAYS` is set. On shutdown they are cancelled and awaited, then the clients and the store are closed.
- Middleware order: `TrustedHosts` (only with `BROKER_TRUSTED_HOSTS`) runs first, then `RequestGuard`, then the routers (`api.public`, `api.router` with `auth.check_bearer`, `inbound.router`).

## Request flow: submit

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant G as RequestGuard (guard.py)
  participant A as submit_job (api.py)
  participant S as Store (store.py)
  participant V as Adapter (providers/)
  participant P as Poller (poller.py)

  C->>G: POST /jobs, bearer token, JSON body
  G->>G: Host check, token check before any read, body size and read timeout
  G->>A: replayed body
  A->>S: Idempotency-Key lookup (repeat answers 200 with the stored job)
  A->>A: validate, check_tool_bounds, check_tools, webhook_url shape, registry and DNS
  A->>A: tiers.choose (cheapest tier that meets the deadline)
  A->>S: one transaction: job and turn 1 in submitting
  A->>V: create, at most 150 s in total
  alt vendor accepted
    A->>S: one transaction: turn and job queued, vendor id, first poll time
    A-->>C: 202 job view
    P->>S: next scan, at most BROKER_POLL_SCAN_SECONDS later, finds the turn when due
  else vendor refused or outcome unknown
    A->>S: one transaction: turn and job failed, ledger row, job.failed delivery
    A-->>C: 422, 429 or 502 with the sanitised vendor message
  end
```

`POST /jobs/{id}/continue` (`api.py` `continue_job` and `_continue`) follows the same pattern for a new turn on an existing job: a check of `after_turn` before the per-job lock (`poller.py` `JobLocks`), the same check again under the lock, the Idempotency-Key replay, the unknown create outcome check (`accept_unknown_outcome`), a reservation of the new turn in `submitting`, the vendor call, and one transaction for the result. A failed follow-up leaves the job in its state and queues no webhook. `POST /jobs/{id}/cancel` (`api.py` `_cancel`) holds the same lock, forwards the cancel with a 30 s limit and records the answer in one transaction.

## Polling

```mermaid
sequenceDiagram
  autonumber
  participant D as Poller.run (poller.py)
  participant S as Store (store.py)
  participant V as Adapter (providers/)
  participant W as WebhookQueue (webhooks.py)

  loop at least every BROKER_POLL_SCAN_SECONDS, or when woken
    D->>S: restore_poll_requests, due_turns (oldest next_poll_at first)
    D->>V: one fetch per due turn, up to BROKER_POLL_CONCURRENCY, each at most BROKER_POLL_FETCH_TIMEOUT_SECONDS
    alt status read
      D->>S: one transaction: turn, job state, ledger row when the turn finished, next poll
      D->>W: enqueue job.<state> in the same transaction when the turn ended
    else fetch failed
      D->>S: failure counters, last_error and backoff, then fail the turn at the limits
    else answer over BROKER_VENDOR_MAX_RESPONSE_BYTES
      D->>S: oversize count, polling stops after 5 in a row
    end
  end
```

The poll loop is `Poller.run`, the fetch is `Poller.poll_turn`, and a status is recorded by `Poller.apply` (through `_record_status`), errors by `_record_error` and oversized answers by `_record_oversized`. The backoff is `Poller.delay`.

## Job and turn state machine

Jobs and turns use one enum and one transition table (`states.py` `JobState`, `TRANSITIONS`). `Store.set_job_state` and `Store.update_turn` refuse a move the table does not allow.

```mermaid
stateDiagram-v2
  [*] --> submitting: POST /jobs or /continue stores the turn
  submitting --> queued: vendor accepted the create
  submitting --> failed: vendor refused, outcome unknown, or startup sweep
  queued --> in_progress
  queued --> cancelling: cancel accepted, vendor not done
  in_progress --> cancelling: cancel accepted, vendor not done
  queued --> requires_action
  queued --> requires_continuation
  queued --> completed
  queued --> incomplete
  queued --> failed
  queued --> cancelled
  in_progress --> requires_action
  in_progress --> requires_continuation
  in_progress --> completed
  in_progress --> incomplete
  in_progress --> failed
  in_progress --> cancelled
  cancelling --> requires_action
  cancelling --> requires_continuation
  cancelling --> completed: the cancel lost the race
  cancelling --> incomplete
  cancelling --> failed
  cancelling --> cancelled
  requires_action --> queued: POST /continue
  requires_continuation --> queued: POST /continue (Google resume)
  completed --> queued: POST /continue
  incomplete --> [*]
  failed --> [*]
  cancelled --> [*]
```

For a follow-up the diagram applies to the new turn. The job keeps its state (`requires_action`, `requires_continuation` or `completed`) while its new turn is `submitting`, and moves to `queued` only when the vendor accepts it; a follow-up that fails leaves the job where it was.

## Webhook flow

```mermaid
flowchart TD
  ended["Turn ended: final state, requires_action or requires_continuation<br>(Poller.apply, Poller._record_error, submit failure, startup sweep)"]
  enqueue["WebhookQueue.enqueue: delivery row in the same transaction<br>(only for a job with webhook_url)"]
  due["WebhookQueue.run: due deliveries, up to BROKER_WEBHOOK_CONCURRENCY"]
  age{"older than BROKER_WEBHOOK_MAX_AGE_SECONDS?"}
  shape["ssrf.check_shape"]
  sign{"_signing_endpoint: recorded registration<br>still registered and still the longest match?"}
  post["sign with every key of that registration,<br>POST through the vetted client<br>(VettingBackend vets DNS again and connects to the vetted IP)"]
  ok{"2xx within BROKER_WEBHOOK_TIMEOUT_SECONDS?"}
  done["delivered"]
  retry["_record_failure: backoff with full jitter,<br>failed after BROKER_WEBHOOK_MAX_ATTEMPTS"]
  giveup["_give_up: failed with the reason, never signed or sent"]

  ended --> enqueue --> due --> age
  age -- yes --> giveup
  age -- no --> shape
  shape -- refused --> retry
  shape -- ok --> sign
  sign -- "no (unbound, removed, or delegated to a longer prefix)" --> giveup
  sign -- yes --> post --> ok
  ok -- yes --> done
  ok -- "no, or a transport error" --> retry --> due
```

All of this is in `webhooks.py` (`WebhookQueue.enqueue`, `deliver`, `_signing_endpoint`, `_give_up`, `_record_failure`) and `ssrf.py` (`check_shape`, `vet_host`, `VettingBackend`, `vetted_client`). The receiver contract (payload, headers, verification) is in the [API reference](api.md#webhook-events).

## Money flow

```mermaid
flowchart LR
  builtin["prices.json (built in)"]
  opfile["BROKER_PRICE_FILE (optional)"]
  table["PriceTable<br>pricing.py, price_file.py<br>validated at startup"]
  usage["Vendor usage and vendor tier<br>(adapter: usage_basis)"]
  classify["billing_class:<br>confirmed, unconfirmed, unbilled"]
  charge["charge: cost at the price in force<br>when the turn finished"]
  ledger[("savings_ledger: one row per UTC day,<br>provider, tier, model")]
  turncost["turn: stored charge<br>(cost_basis ledger)"]
  savings["GET /savings: totals (confirmed)<br>and unconfirmed (partial estimates)"]
  estimate["POST /jobs estimate and tier choice<br>(tiers.choose)"]

  builtin --> table
  opfile --> table
  table --> estimate
  usage --> classify --> charge
  table --> charge
  charge --> ledger
  charge --> turncost
  ledger --> savings
```

- A finished turn is priced once, in the transaction that finishes it: `Store.update_turn` calls `_ledger_turn`, which uses `pricing.charge` and `billing_class`, adds the result to the ledger row and stores the same charge on the turn (`_mark_ledgered`). A purge ledgers any finished turn that is not ledgered yet before it deletes it.
- `GET /savings` (`api.py` `savings`) reads only the ledger (`Store.ledger_entries`) in a worker thread; confirmed turns go to `totals`, the others to `unconfirmed` with `partial_estimate_standard_usd` and `partial_estimate_requested_tier_usd`. Details and the token class rules are in [Tier choice and savings](savings.md).

## Trust boundaries

```mermaid
flowchart LR
  subgraph env["Environment (operator)"]
    secrets["BROKER_API_TOKEN, OPENAI_API_KEY,<br>OPENAI_WEBHOOK_SECRET, GOOGLE_ACCESS_TOKEN,<br>BROKER_WEBHOOK_ENDPOINTS keys"]
  end
  subgraph inb["Inbound, untrusted"]
    clients["API clients"]
    events["POST /webhooks/openai"]
  end
  subgraph core["Broker process"]
    cfg["Settings: SecretStr<br>config.py"]
    redact["Log redaction and sanitising<br>logging.py"]
    gate["RequestGuard: token before body,<br>body limits, Host check<br>guard.py, auth.py"]
    verify["Signature over raw body, 300 s window,<br>webhook-id dedupe<br>inbound.py, webhooks.verify"]
    tools["Tool credential check<br>tool_policy.py"]
    db[("SQLite: no secrets stored,<br>secure_delete, WAL checkpoint")]
  end
  subgraph outb["Outbound"]
    vendors["Vendor APIs: bounded answers,<br>gzip and deflate only<br>providers/http.py"]
    hooks["Webhook receivers: registered prefixes,<br>SSRF vetting at submit and connect<br>ssrf.py"]
  end

  secrets --> cfg --> redact
  clients --> gate --> tools --> db
  events --> verify
  cfg -- "vendor keys" --> vendors
  cfg -- "endpoint keys (signing only)" --> hooks
```

- Secrets: read from the environment only (`config.py` `Settings`, held as `SecretStr`), never written to SQLite, never returned, and redacted from every log record (`logging.py` `register_secrets`, `redact`, `RedactingFilter`). Vendor error text passes `logging.py` `sanitise` before it is stored or returned.
- Inbound: every route except `/health` and `/webhooks/openai` needs the bearer token, checked in `guard.py` `RequestGuard` before any body is read, and again by `auth.py` `check_bearer`. `/webhooks/openai` is verified over the raw body (`inbound.py` `openai_webhook`, `webhooks.py` `verify`) and only requests a re-fetch; no state is taken from the payload. Tool declarations with credentials are refused at submit (`tool_policy.py` `check_tools`).
- Outbound to vendors: `providers/http.py` reads every answer up to `BROKER_VENDOR_MAX_RESPONSE_BYTES` after decoding and accepts gzip and deflate only. Outbound to receivers: `ssrf.py` refuses non-public targets at submit and again at connect, and the delivery client follows no redirects, ignores proxy variables and keeps no cookies.
- At rest: SQLite runs with `secure_delete` on; purged content leaves the files once a WAL checkpoint succeeds (`retention.py` `Checkpointer`). The database holds job content in plain text; see [Limits](limits.md).

## States

Broker states: `submitting` (broker only), `queued`, `in_progress`, `requires_action`, `requires_continuation` (Google only), `completed`, `incomplete`, `failed`, `cancelling` (broker only) and `cancelled`. There is no `expired` state because neither vendor reports one. A turn past its target plus grace keeps being polled and is flagged `overdue: true`, also while its fetches fail. Turns on best-effort tiers have no target and are never flagged.

`submitting` is written before the vendor create call and left once the vendor answers. A vendor create has a total limit of 150 seconds (`api.py` `_vendor_create`). When it runs out after the answer named the turn, the turn is kept under that id, `queued` and polled; while the broker waited to retry after a `429`, the answer is `429` "vendor create answered HTTP 429 and was not accepted within 150 s; nothing started"; while it waited after attempts that could not be sent, `502` "vendor create could not be sent within 150 s; nothing was sent" (both started nothing, at zero cost); otherwise `502` "vendor create did not answer within 150 s; outcome unknown, check the vendor console". One process owns the database, so at startup every job and turn still in `submitting`, whatever its age, lost its create to a process stop. The startup sweep marks it `failed` with `last_error` "submit outcome unknown; check the vendor console", because the vendor may or may not have started it, and queues `job.failed` for a job with a `webhook_url` in the same transaction, so a second restart does not queue it again. Each turn it fails is ledgered in the same transaction as an unconfirmed turn of unknown amount (`usage_basis` `uncounted`), because the vendor may have billed it. The sweep runs only at startup, because while the broker runs a submit in flight is in `submitting` too.

`/continue` does the same for the new turn: the turn is stored as `submitting` while the job keeps its state. A vendor refusal marks that turn `failed` and leaves the job continuable; the failed turn is the job's latest turn, so the next `/continue` sends `after_turn` with its `seq` and chains on the last turn the vendor accepted. A follow-up turn left in `submitting` by a process stop becomes `failed`, the job keeps its state, and `last_error` records that a follow-up was being created when the broker stopped and the vendor may have started and billed it (facts only; the next `/continue` answer says how to continue, with `accept_unknown_outcome`).

After the sweep, startup reconciliation (`Poller.reconcile`) looks for jobs still `queued`, `in_progress` or `cancelling` whose newest turn with a vendor id has already finished. It is a defensive check: this release writes a finished turn and its job in one transaction, so only a write outside the broker (a second process, a hand edit, an inconsistent restore) leaves such a job. Each one gets the state and error of that turn and its webhook is queued; a warning logs the number of jobs fixed. Each recorded poll outcome (turn, job state, webhook, next poll), and each group of writes on submit, continue and cancel, is one SQLite transaction, so a stop leaves all of it or none.

A failed fetch is counted per turn and shown at once in the job's `last_error` (sanitised), with the number of consecutive failures; the next status read clears it when it ends a run. The note "not sent to the vendor, not counted; still polling" is cleared by the next status read as well. After `BROKER_POLL_MAX_NOT_FOUND` consecutive vendor `404` answers (for example a Google interaction past its 7-day retention) the turn and the job become `failed` with an error that says so, and the `job.failed` webhook fires. The counting rules are in `poller.py` (`count_answer`, `count_cancel`). They apply alike to a fetch result that is recorded and to one dropped because a cancel or continue holds the job (it is then read again later). A status that was read, or an oversized `2xx`, ends the run of failed fetches; a `2xx` that cannot be read or parsed (not JSON, a refused or corrupt coding, a broken body, nested deeper than 128 levels) counts as a failed fetch; a `404` adds to the `404` run and any other answer ends it. A fetch or cancel that was never sent (no pool slot, no connection, a refused proxy tunnel) counts toward no limit and ends no run: the turn is polled again with the normal backoff and the job's `last_error` says "not sent to the vendor, not counted; still polling", so a network outage does not fail live turns. A cancel is not a fetch: a `404` to it adds to the `404` run, a `2xx` ends that run, and a failed cancel (a `5xx`, a timeout, a broken connection, an answer that cannot be parsed) counts nowhere. Whether to fail or stop the turn is decided only on a recorded fetch result. After `BROKER_POLL_MAX_FETCH_FAILURES` consecutive failed fetches (for example a revoked key), `404` answers included, the turn and the job become `failed` with the count and the last sanitised error, and `job.failed` fires; the vendor may still finish the turn. A fetch answer larger than `BROKER_VENDOR_MAX_RESPONSE_BYTES` is not counted as a failure; only after 5 such answers in a row is the turn no longer polled until the limit is raised (see [Vendor calls](#vendor-calls)), and any other fetch answer resets that count. The count, its limit and the stop are stored in the turn (`oversize_count`, `oversize_limit`, `oversize_stopped`), so a cancel, also a failed one, leaves them as they are, and a restart with a higher limit resumes the turn. A local polling failure on a turn that holds usage from an earlier response marks that usage `interim`, so it is not confirmed. Each fetch has a total limit of `BROKER_POLL_FETCH_TIMEOUT_SECONDS` (90 seconds by default), and a fetch that hits it counts as a failure and backs off like any other.

Polling is scheduled per turn. Each turn keeps its own next poll time; the dispatcher starts one fetch per due turn, oldest due first, up to `BROKER_POLL_CONCURRENCY` at once, and never waits for a running fetch before it starts the next due turn, so one slow vendor answer delays only its own job. A turn is never fetched twice at once. The dispatcher looks again when a fetch finishes, on an inbound OpenAI event, at the earliest next poll time, and at least every `BROKER_POLL_SCAN_SECONDS`. An inbound event never delays a turn's next poll: it moves the poll to now at the latest, and a turn asked for by several events keeps the time of its first open event in the oldest-first order, so later events cannot push it back behind other due turns. A reminder that arrives while the turn is being fetched is not answered by that fetch, because the vendor may have answered before the event; the turn is due again from the reminder's own time once the fetch is recorded, and other due turns are not held back. On shutdown, fetches in flight are cancelled and those turns are polled again after the restart; a turn with an open inbound poll request is polled at once after the restart. A job whose provider is no longer configured on the broker is not polled; its `last_error` says so, and the broker checks again at the poll cap. Poll and webhook backoff are computed so that they cannot overflow, however many attempts a turn or delivery has.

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

Fake models: `fake-ok` completes, `fake-fail` fails, `fake-tool` stops in `requires_action` with one tool call and completes after tool results, `fake-expire` runs past its window and then fails, `fake-incomplete` ends `incomplete`, `fake-slow` finishes at 1.5 times its window (so it goes overdue first), and `fake-cancel-race` completes while a cancel returns `completed`. Usage is fixed so savings are testable: 1000 input, 200 cached and 500 output tokens for a completed or incomplete turn, 800 input and 100 output for the `fake-tool` turn that asks for the tool call, and no usage for `fake-fail`.

## Vendor calls

- OpenAI: `POST /v1/responses` with `background: true`, `store: true` (follow-ups and retrieval need the stored response), `service_tier: "default"` (windows require Standard processing), no `stream`, and for `2h` and `8h` also `background_options: {completion_window, continuation_id}`. The `continuation_id` is set on the first turn only when `turns_expected > 1`; follow-ups send it exactly when the first turn did. `2h` and `8h` are rejected with `422` for models outside their model list (the four beta models, plus any that an operator price file adds through `tier_models`); `soonest` works with any model. Stored responses fall under OpenAI's application state retention (30 days by default).
- Google: `POST https://aiplatform.googleapis.com/v1/projects/{project}/locations/global/interactions` with `background: true` and `store: true`, plus `service_tier: "deferred"` on the `deferred` tier; the `standard` tier sends no `service_tier` (`providers/google.py` `build_body`). Only the global endpoint supports Deferred. Auth is an OAuth bearer token, static or through ADC with refresh.
- Tools and vendor options, OpenAI (checked 29 Nov 2026): `tools` go into the create body as written, in the Responses format (`{"type": "function", "name", "description", "parameters", "strict"}`), on every turn; the follow-up sample in the [function calling guide](https://developers.openai.com/api/docs/guides/function-calling) passes `tools` again with `previous_response_id`. `vendor_options` accepts `tool_choice`, `parallel_tool_calls`, `reasoning`, `text`, `temperature` and `top_p`, each a create body parameter in the [Responses create reference](https://developers.openai.com/api/docs/api-reference/responses/create).
- Tools and vendor options, Google (checked 29 Nov 2026 on the [Interactions API reference](https://docs.cloud.google.com/gemini-enterprise-agent-platform/reference/models/interactions-api)): `tools` go into the top-level `tools` field as written, in the Interactions format (`{"type": "function", "name", "description", "parameters"}`), on every turn, a resume included. `vendor_options` accepts top-level `response_format` and `generation_config`; inside `generation_config` only `temperature`, `top_p`, `seed`, `stop_sequences`, `thinking_level`, `thinking_summaries` and `tool_choice` (the reference lists `tool_choice` inside `GenerationConfig`). The broker merges it with its own `max_output_tokens`, and the broker's value wins.
- Any other `vendor_options` key gets `422` naming the allowed keys, so the broker's own fields (model, input, background, store, service tier, stream, window options, previous id, continuation token, instructions, `max_output_tokens`) cannot be overridden. The broker checks only these keys, not their values or the tool declarations; the vendor does, and a vendor `400` becomes `422`.
- Create calls are retried only when they cannot have reached the vendor or the vendor answered `429`. A call that failed before its request was written (no free connection in the pool, no TCP or TLS connection, a proxy that refused the tunnel: `PoolTimeout`, `ConnectError`, `ConnectTimeout`, `ProxyError` in `providers/http.py`) is recorded as not sent; a create series is not sent only when every attempt was and the series ended within the 150 s create limit (with the 10 s pool wait, three attempts without a free connection end within about 93 s), and when the vendor answered `429` before, the `429` is reported. A `2xx` vendor answer nested deeper than 128 levels (`ANSWER_DEPTH`) is handled as not JSON on every Python version: a failed fetch, or for a create an unknown outcome unless its start names a complete vendor id, which is then kept. Only a `2xx` answer is a vendor answer: any other status is final once its headers arrive, and its diagnostic body is read within 64 KiB and 32 nesting levels and is optional, so a body that times out or cannot be parsed keeps the status. A timeout or dropped connection after the request was sent is never retried, because a second create could start a second billed job; the API then returns `502` saying the outcome is unknown. Vendor `5xx` on create is not retried either. A vendor `429` that remains after the retries is returned as `429`. Each create has a total limit of 150 seconds, each fetch one of `BROKER_POLL_FETCH_TIMEOUT_SECONDS` (90 by default); httpx timeouts apply per read only. Reads are retried by the poller on its normal backoff; fetch errors show in the job's `last_error`, and repeated vendor `404` answers or `BROKER_POLL_MAX_FETCH_FAILURES` consecutive failures fail the turn (see [States](#states)).
- Content coding: every vendor call sends `Accept-Encoding: gzip, deflate`, and the broker decodes gzip and deflate itself in bounded steps, so `BROKER_VENDOR_MAX_RESPONSE_BYTES` holds during decoding: a compressed answer is refused once its decoded size passes the limit. The decoded body goes into one bounded buffer: reading and decoding one answer holds the decoded body (at most the limit plus about an eighth of growth margin, briefly twice the limit while the buffer grows), one 64 KiB input step and the decoder state, however the answer is split into reads. The bound covers reading and decoding only: parsing the JSON afterwards can allocate several times the decoded size. The outcome does not depend on how the answer is split into reads. The compressed bytes are bounded too, at the limit plus an eighth plus 128 KiB (`providers/http.py` `raw_budget`), and an answer over that is refused as oversized like a decoded answer over the limit. A gzip or deflate answer must be complete (a missing trailer is refused), a gzip answer of up to 16 members (`MAX_GZIP_MEMBERS`) is decoded member by member and one with more is refused, and bytes after the end of the compressed stream, trailing zero padding included, are refused as a malformed vendor answer. An answer with any other content coding (br, zstd, compress), stacked codings or corrupt compressed data is refused: a failed fetch or cancel, an unknown outcome for a create.
- Response size: every vendor answer (create, fetch, cancel) is streamed and read up to `BROKER_VENDOR_MAX_RESPONSE_BYTES` (16 MiB by default), counted after content decoding; a larger answer is not buffered or parsed. Without content coding, a declared `Content-Length` over the limit is refused after the first 64 KiB. Oversized fetch answers are counted per turn and never count towards `BROKER_POLL_MAX_FETCH_FAILURES`. Until the fifth in a row, the turn is polled at the normal backoff and the job's `last_error` reads "BROKER_VENDOR_MAX_RESPONSE_BYTES=<limit>: oversized fetch <n> of 5 for vendor id <id>, still polling; ..."; an answer that fits resets the count. After 5 in a row the broker stops polling the turn. The job keeps its state, and its `last_error` and the turn's `error` read "BROKER_VENDOR_MAX_RESPONSE_BYTES=<limit>: polling stopped after 5 oversized fetch answers in a row for vendor id <id>; the vendor still holds the turn; set BROKER_VENDOR_MAX_RESPONSE_BYTES above <limit> and restart the broker to read it; ...". To recover, raise `BROKER_VENDOR_MAX_RESPONSE_BYTES` above the limit named in that message and restart: the turn is fetched at once. A restart with the same or a lower limit leaves it stopped and logs a warning. An inbound OpenAI event for a stopped turn triggers one fetch, which stops it again when the answer is still too large. A create over the limit, or one refused as malformed (a stream cut short, bytes after its end, too many gzip members), is an unknown outcome; when the decoded start of the answer holds a complete top-level `id` string within its first 64 KiB (found by a structural scan that skips nested values and strings), the turn is kept as `queued` with that id and polled. Whether such a create keeps its vendor id depends on its bytes only: an id is taken from a body cut short or followed by other data, and from the gzip members before a corrupt one, never from a corrupt first member. Vendor error answers over 64 KiB, or with a refused content coding, are reported as `HTTP <status>` without the vendor's message. JSON parsing stays on the event loop (measured: a parse in a worker thread stalled the loop as long, because the parser holds the GIL), so the limit also bounds that stall, about 16 ms at the default.
- OpenAI: the adapter keeps the response's `service_tier` as the turn's `vendor_tier` and `refusal` content apart from `output_text`, and marks a failed or cancelled response with usage `undocumented`. Google: the adapter keeps `service_tier`, and applies the Deferred failure rules only when the response names the Deferred tier: `partial` with model output or function call steps, `unbilled` without. Any other failure, and a cancelled interaction, is `undocumented` with usage and `uncounted` without. A token count is valid only as an integer from 0 to 10^12 (`providers/base.py` `MAX_TOKEN_COUNT`); any other value (negative, larger, fractional, boolean or text) makes the turn's usage unknown (`uncounted`), and the vendor id and the outcome are kept. Both treat a usage object without the input or output count (OpenAI `input_tokens`, `output_tokens`; Google `total_input_tokens`, `total_output_tokens`) as unknown counts, not zero: the turn has no usage, and its `usage_basis` is `uncounted` unless the outcome sets another one (a Google failure).
- No streaming in v1.

## Security controls

- API access needs the bearer token, compared in constant time. An ASGI middleware checks it from the headers before any body is read, and limits body size (`BROKER_MAX_BODY_BYTES`, 64 KiB for `/webhooks/openai`) by `Content-Length` and while reading, so an unauthenticated client cannot make the broker buffer a large body. The whole body must arrive within `BROKER_BODY_READ_TIMEOUT_SECONDS` (`408` otherwise), `/health` never reads one, and unsupported methods on public paths get `405` before any read. Run the broker behind a TLS reverse proxy; `compose.yaml` binds to `127.0.0.1` only. Enforce the Host on the proxy, and optionally in the broker with `BROKER_TRUSTED_HOSTS`; trailing-slash redirects are off, so no `Location` is built from the Host. The image limits admission with uvicorn `--limit-concurrency 256`; set an equivalent limit on the proxy or in your own uvicorn command.
- Webhook signing: each receiver has its own keys in `BROKER_WEBHOOK_ENDPOINTS`, no key is shared, and a `webhook_url` must match a registered endpoint (see [Endpoint registry and keys](configuration.md#endpoint-registry-and-keys)). Endpoint keys are added to the log redaction and never appear in errors, `repr`, `/health` or the startup log, which logs the endpoint count only.
- Tool declarations with credentials are refused at submit, by field name, URL shape and known credential formats, and job detail never returns credential fields (see [Tool declarations](api.md#tool-declarations)). Each job's webhook deliveries are signed only with the keys of the registration it was submitted under.
- Vendor keys, webhook secrets and the API token come from the environment only. They are never stored in SQLite, never returned, and redacted from logs: a filter rewrites every record (`Authorization`, `x-goog-api-key` and `api-key` values, bearer values, key shapes, and every configured secret). Vendor error messages pass through a sanitiser before they are stored or returned. A test runs a full job with sentinel secrets and checks logs, responses, the outbound webhook request and the database file.
- Outbound webhooks (SSRF): `https` only by default, no credentials in the URL, an optional port allowlist, and non-canonical IPv4 forms (`2130706433`, `0x7f.1`, `0177.0.0.1`, `127.1`) are refused. The host is resolved and every address must be public: private, loopback, link-local (including `169.254.169.254`), multicast, reserved, unspecified, CGNAT `100.64.0.0/10`, IPv6 ULA, IPv6 site-local `fec0::/10`, the IPv4-mapped and IPv4-compatible forms of those, NAT64, 6to4 and Teredo are refused. URLs with dot segments (also `%2e%2e`), an encoded slash or backslash (`%2F`, `%5C`) in the path, or a backslash anywhere are refused, so the path matched against the endpoint registry is the path the receiver serves. The submit-time lookup has a total deadline (`BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS`) and at most `BROKER_WEBHOOK_DNS_CONCURRENCY` lookups in flight, so a slow resolver can neither hold requests nor fill the thread pool; a lookup keeps its slot until it really ends. The check runs at submit and again at every delivery, inside a custom network backend that connects to the vetted IP itself while TLS keeps the original hostname for SNI and certificate checks. That closes the DNS rebinding gap. httpx has no public hook for the network backend, so the broker sets it through httpx and httpcore internals; `pyproject.toml` bounds them to `httpx<0.30` and `httpcore<1.1`, and the broker refuses to start if the webhook connection pool would not use the vetting backend. The delivery client follows no redirects, ignores proxy environment variables, and never stores or sends cookies, so a cookie set by one receiver cannot reach a later callback. When a hostname resolves to a refused address, the error names the class (private, loopback, link-local and so on) but not the address, so the API cannot be used to map internal DNS names; a literal IP in the URL is echoed. `BROKER_WEBHOOK_ALLOW_PRIVATE=true` lifts the private and loopback block for local tests, but link-local targets stay refused in every mode, because that range holds the cloud instance metadata service (`169.254.169.254`): `169.254.0.0/16` and `fe80::/10`, link-local IPv4 inside IPv4-mapped, IPv4-compatible, IPv4-translated, NAT64 (`64:ff9b::/96`), 6to4 and Teredo addresses, the whole NAT64 local-use range `64:ff9b:1::/48`, and the metadata addresses outside link-local (`fd00:ec2::254` on AWS, `100.100.100.200` on Alibaba Cloud, `168.63.129.16` on Azure), at submit and at connect.
- Inbound OpenAI events are verified over the raw body with a constant-time compare and a 300 second window, and only trigger a re-fetch. `webhook-timestamp` must be 1 to 12 ASCII digits, and a verified `webhook-id` is not scheduled twice.
- Vendor answers are read up to `BROKER_VENDOR_MAX_RESPONSE_BYTES` after content decoding, gzip and deflate are decoded in bounded steps and other codings are refused, and tool declarations are bounded in depth and size, so a large or highly compressed answer or a large declaration cannot fill memory or stall the event loop for long.
- The image runs as uid 10001 with data in the `/data` volume. `compose.yaml` adds a read-only root filesystem, a `tmpfs` for `/tmp`, all capabilities dropped and `no-new-privileges`; set the same when you run the image another way (the CI smoke test does).
- Pinned build inputs (read on 29 Nov 2026): the `Dockerfile` pins `python:3.12-slim` (Python 3.12.16 on Debian trixie) and the uv image (0.13.0) by digest, and every workflow in `.github/workflows/` pins each action by full commit SHA with its tag in a comment. Update a tag and its digest or SHA together; Dependabot proposes these updates. The build backend is pinned (`hatchling==1.33.0`), its build dependencies are pinned in `[tool.uv] build-constraint-dependencies` (`editables==0.6` included, which hatchling's editable hook asks for during `uv sync`) and recorded in `uv.lock`, a CI step installs that constraint set and fails when any requirement of the pinned backend, its hooks included, is not pinned there, CI installs uv 0.13.0 with a required checksum and runs every step with `--locked`, and the image build uses `uv sync --locked`, so a `pyproject.toml` change without a new lock fails CI and the image build. To update the backend, change both lists, run `uv lock`, commit `uv.lock`, and let that CI step confirm the list is complete.
- Configuration errors never echo the rejected value, so a mistyped secret does not end up in startup logs. Operator price file errors name the place and the rule, never a price value.
- `/health` needs no token and therefore shows only counts, ages and a status, from a cached snapshot, so an unauthenticated caller can neither read job data nor make the broker run its count queries more often than every 5 seconds.
