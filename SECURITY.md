# Security policy

## Reporting a vulnerability

Report vulnerabilities privately through GitHub private vulnerability reporting: open the repository's Security tab and choose "Report a vulnerability". Do not open a public issue, pull request or discussion for a security problem.

Include the affected version or commit, a description of the impact, and the steps or a minimal request that reproduces it. You will get an acknowledgement in the advisory thread, and the fix is coordinated there before any public disclosure.

## Supported versions

Only the latest release receives security fixes.

## Scope

In scope: the broker service in this repository, including authentication, secret handling, webhook signing and verification, and the SSRF protection of outbound webhooks.

Out of scope: vulnerabilities in the vendor APIs themselves, and deployments that set `BROKER_WEBHOOK_ALLOW_PRIVATE=true` or `BROKER_WEBHOOK_ALLOW_HTTP=true`, which are meant for local tests only.

## Protections

This section describes what the broker enforces as of 1.3.0. The README, Security notes, has the full SSRF and secret-handling rules.

Webhook signing

- Outbound deliveries follow [Standard Webhooks](https://github.com/standard-webhooks/standard-webhooks) with one key set per receiver. `BROKER_WEBHOOK_ENDPOINTS` maps each receiver's URL prefix to its own `whsec_` keys: 1 to 4 per endpoint, each 24 to 64 bytes, at most 64 endpoints. A key may not appear twice anywhere, so one receiver cannot forge deliveries that another accepts.
- Every key of the endpoint signs each delivery and `webhook-signature` holds one `v1,` value per key. Add the new key, move the receiver to it, then remove the old one.
- The key is looked up when the delivery is sent. A delivery whose endpoint was removed, or that is older than `BROKER_WEBHOOK_MAX_AGE_SECONDS`, is failed without being signed or sent.
- `BROKER_WEBHOOK_SECRET` (one key for every receiver, up to 1.2) is refused at startup.
- Inbound OpenAI events are verified over the raw body with a 300 second window. `webhook-timestamp` must be 1 to 12 ASCII digits. A verified `webhook-id` is kept for 660 s (at most 10,000 ids), and a repeat schedules nothing.

Tool declarations

- A submit is refused with `422` when a tool declaration carries a credential: a credential-named field (for example `authorization`, `headers`, `key`, `token`, `api_key`, or a name ending in `token`, `secret`, `password`, `apikey`, `accesskey` or `subscriptionkey`), a URL with userinfo or a credential query or fragment parameter (for example `key`, `sig`, `jwt`, `X-Goog-Signature`, `X-Amz-Credential`, or a name ending in `signature`), any string value that is such a URL, or a `Bearer ...` value. The message names paths only, never a value. Function schemas are not inspected, so a parameter called `password` is allowed.
- Job detail never returns such fields, also for rows stored by earlier versions. Schema migration 7 removes them from the database on the first start of 1.3 and zeroes the old values in the database pages. Copies outside the database files (backups, snapshots) are not reached: rotate any credential that was sent in a tool declaration to an earlier version.
- Limit: the check is by name and shape. It guards against accidental disclosure and is not a guarantee: a token in a URL path, or under an unremarkable field name, is not detected. There are no secret references, so tools that need credentials (MCP servers with auth, connectors) cannot be used through the broker.

Outbound requests (SSRF)

- On top of the private, loopback, link-local, metadata and translated address checks, 1.3 refuses IPv6 site-local addresses (`fec0::/10`), as literals, in DNS answers and at connect.
- Webhook URLs and endpoint prefixes with dot segments (also `%2e%2e`), a percent-encoded slash or backslash (`%2F`, `%5C`) in the path, or a literal backslash anywhere are refused and never match an endpoint, so the matched path is the path the receiver serves. Limit: double-encoded forms (`%252F`, `%252e%252e`) are not refused; they matter only for a receiver that decodes the path twice.
- Callbacks never store or send cookies, follow no redirects and ignore proxy environment variables.

Resource limits

- A request body must arrive within `BROKER_BODY_READ_TIMEOUT_SECONDS` (default 30), or the broker answers `408`. `GET` and `HEAD /health` never read a body, and other methods on public paths get `405` before any read.
- The submit-time DNS lookup of a webhook host has a total deadline (`BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS`, default 5) and at most `BROKER_WEBHOOK_DNS_CONCURRENCY` (default 8) lookups in flight; both cases answer `503` with `Retry-After: 5`.
- `BROKER_TRUSTED_HOSTS` refuses other Host headers with `400` before auth, except on `GET` and `HEAD /health`. Trailing-slash redirects are off. Enforce the Host on the proxy in front as well.
- The container image limits admission with uvicorn `--limit-concurrency 256`: further requests get uvicorn's own `503`. It is not a cap on accepted sockets. Set the same limit on the proxy, or in your own uvicorn command when you run the broker without the image.
- Vendor answers are read up to `BROKER_VENDOR_MAX_RESPONSE_BYTES` (default 16 MiB) after content decoding. Limit: one network chunk is decoded whole before the size check, so a compressed answer can expand one chunk in memory before it is refused.
- Tool declarations are limited to 64 nesting levels each and 262,144 bytes in total.

Data at rest

- SQLite runs with `secure_delete` on. After a purge or the migration 7 rewrite the broker records a pending checkpoint and runs `wal_checkpoint(TRUNCATE)`. Another connection (a reader, a backup, the `sqlite3` shell) can block it; the checkpoint then stays pending, every later retention sweep retries it and logs a warning while it is blocked, and until one succeeds purged or rewritten content may remain in the database files. Without `BROKER_RETENTION_DAYS` there is no sweep to retry a blocked migration 7 checkpoint, so keep other connections off the database file during the first start of 1.3.

Build

- The build backend is pinned (`hatchling==1.33.0`) with its build dependencies in `[tool.uv] build-constraint-dependencies`, recorded in `uv.lock`. CI pins uv 0.13.0 with a required checksum and runs with `--locked`, the image build uses `uv sync --locked`, base images are pinned by digest and CI actions by commit SHA. Limit: build dependencies are pinned by version, not by file hash.
