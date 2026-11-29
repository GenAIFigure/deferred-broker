# Security policy

## Reporting a vulnerability

Report vulnerabilities privately through GitHub private vulnerability reporting: open the repository's Security tab and choose "Report a vulnerability". Do not open a public issue, pull request or discussion for a security problem.

Include the affected version or commit, a description of the impact, and the steps or a minimal request that reproduces it. You will get an acknowledgement in the advisory thread within 5 working days and a first assessment (accepted or not, and the planned fix) within 14 days. The fix is coordinated in the advisory thread before any public disclosure, and the advisory is published with the release that fixes it.

## Supported versions

Only the latest release receives security fixes. Pre-release builds (1.0, 1.1, 1.2 and earlier 1.3 builds) were never published and are not supported.

## Scope

In scope: the broker service in this repository, including authentication, secret handling, webhook signing and verification, and the SSRF protection of outbound webhooks.

Out of scope: vulnerabilities in the vendor APIs themselves; deployments that set `BROKER_WEBHOOK_ALLOW_PRIVATE=true` or `BROKER_WEBHOOK_ALLOW_HTTP=true`, which are meant for local tests only; the fake provider; and access by a holder of the broker token to job content, which every token holder can read by design. The known gaps in [docs/limits.md](docs/limits.md) are documented limits, not vulnerabilities; a way to make them worse than documented is in scope.

## Automated checks

CI runs on every push and pull request: lint, format and type checks and a lock check (on Python 3.12), the full test suite on every supported Python version (3.12, 3.13, 3.14), a container build with a smoke test, a dependency audit of the locked packages (`pip-audit`, pinned) and an image scan (Trivy, pinned). CodeQL analyses the Python code, Dependabot proposes updates for the Python packages, GitHub Actions and the Docker base images, and OpenSSF Scorecard checks the repository settings. Every action is pinned by full commit SHA. The workflows are in [.github/workflows](.github/workflows).

## Protections

This section describes what the broker enforces as of 1.3.0. [docs/architecture.md](docs/architecture.md#security-controls) has the full SSRF and secret-handling rules and the trust boundary diagram.

Webhook signing

- Outbound deliveries follow [Standard Webhooks](https://github.com/standard-webhooks/standard-webhooks) with one key set per receiver. `BROKER_WEBHOOK_ENDPOINTS` maps each receiver's URL prefix to its own `whsec_` keys: 1 to 4 per endpoint, each 24 to 64 bytes, at most 64 endpoints. A key may not appear twice anywhere, so one receiver cannot forge deliveries that another accepts.
- Every key of the endpoint signs each delivery and `webhook-signature` holds one `v1,` value per key. Add the new key, move the receiver to it, then remove the old one.
- Each job records the registration (prefix) its `webhook_url` matched at submit, and its deliveries are signed with that registration's keys as configured when the delivery is sent. Signing never moves to another registration: a broader prefix that still covers the URL does not take over when the recorded one is removed, and a more specific prefix added later does not take over existing jobs. When a later, more specific registration covers a job's `webhook_url`, the job's pending and later deliveries fail permanently with a recorded reason and are neither signed with either key nor sent. A job without a recorded registration is never sent.
- A delivery whose registration was removed, or that is older than `BROKER_WEBHOOK_MAX_AGE_SECONDS`, is failed without being signed or sent.
- `BROKER_WEBHOOK_SECRET`, one key shared by every receiver, is refused at startup.
- Inbound OpenAI events are verified over the raw body with a 300 second window. `webhook-timestamp` must be 1 to 12 ASCII digits. A verified `webhook-id` is kept for 660 s (at most 10,000 ids), and a repeat schedules nothing. An event for a response id that no turn has is answered `ignored` and its id is not kept, so a repeat is handled again; it costs one indexed lookup, and only signed deliveries inside the 300 s window get that far.

Tool declarations

- A submit is refused with `422` when a tool declaration carries a credential: a credential-named field (for example `authorization`, `headers`, `key`, `token`, `api_key`, or a name ending in `token`, `secret`, `password`, `apikey`, `accesskey` or `subscriptionkey`), a URL with userinfo or a credential query or fragment parameter (for example `key`, `sig`, `jwt`, `X-Goog-Signature`, `X-Amz-Credential`, or a name ending in `signature`), any string value that is such a URL, or a `Bearer ...` value. The message names paths only, never a value. Function schemas are not inspected, so a parameter called `password` is allowed.
- Also refused: any configuration string, prose included, that holds a well-known credential format (`sk-` keys, Stripe, `whsec_`, GitHub, GitLab, Slack, AWS access key ids, Google API keys and OAuth tokens, Hugging Face, npm, PyPI, Shopify, SendGrid, JWTs), and a tool URL whose percent-decoded path segment, query value or fragment value holds such a format, a JWT, or an opaque run of 32 or more base64, base64url or hex characters that looks random. Hyphenated UUIDs, dates, versions, slugs, CamelCase names and a whole path segment that is a lowercase SHA-1 or SHA-256 digest are accepted. A `data:` URL is content, not an address: only the known formats apply to it. [docs/api.md](docs/api.md#tool-declarations) lists the refused shapes and the measured rates (0.17 percent of random keys missed, 0.21 percent of names and slugs wrongly refused).
- Job detail never returns such fields.
- Limit: the check is by name and shape. It guards against accidental disclosure and is not a guarantee or a secret store; do not place credentials in tool declarations. Not detected: a credential shorter than 32 characters in a URL without a known prefix, a lowercase hex credential of exactly 40 or 64 digits as a whole URL path segment (the shape of a commit or content hash), a credential in a host name label without a known prefix, an opaque credential outside a URL under an unremarkable field name, and a credential split over several fields. There are no secret references, so tools that need credentials (MCP servers with auth, connectors) cannot be used through the broker.

Outbound requests (SSRF)

- On top of the private, loopback, link-local, metadata and translated address checks, the broker refuses IPv6 site-local addresses (`fec0::/10`), as literals, in DNS answers and at connect.
- Webhook URLs and endpoint prefixes with dot segments (also `%2e%2e`), a percent-encoded slash or backslash (`%2F`, `%5C`) in the path, a literal backslash anywhere, or a path byte in another than its one accepted spelling (letters, digits and `- . _ ~ ! $ & ' ( ) * + , ; = : @` literally, every other byte percent-encoded; a `%` without two hex digits and `//` are refused too) are refused and never match an endpoint, so the matched path is the path the receiver serves and has one spelling. Hex digits of percent-encodings may be in either case. Limit: double-encoded forms (`%252F`, `%252e%252e`) are not refused; they matter only for a receiver that decodes the path twice.
- Callbacks never store or send cookies, follow no redirects and ignore proxy environment variables.

Resource limits

- A request body must arrive within `BROKER_BODY_READ_TIMEOUT_SECONDS` (default 30), or the broker answers `408`. `GET` and `HEAD /health` never read a body, and other methods on public paths get `405` before any read.
- The submit-time DNS lookup of a webhook host has a total deadline (`BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS`, default 5) and at most `BROKER_WEBHOOK_DNS_CONCURRENCY` (default 8) lookups in flight; both cases answer `503` with `Retry-After: 5`.
- `BROKER_TRUSTED_HOSTS` refuses other Host headers with `400` before auth, except on `GET` and `HEAD /health`. Trailing-slash redirects are off. Enforce the Host on the proxy in front as well.
- The container image limits admission with uvicorn `--limit-concurrency 256`: further requests get uvicorn's own `503`. It is not a cap on accepted sockets. Set the same limit on the proxy, or in your own uvicorn command when you run the broker without the image.
- Vendor answers are read up to `BROKER_VENDOR_MAX_RESPONSE_BYTES` (default 16 MiB) after content decoding. The broker sends `Accept-Encoding: gzip, deflate` and decodes those itself in bounded steps into one buffer, so a compressed answer is refused once its decoded size passes the limit. Reading and decoding one answer holds the decoded body (at most the limit plus about an eighth of growth margin, briefly twice the limit while the buffer grows), one 64 KiB input step and the decoder state, however the answer is split into reads. That bound covers reading and decoding only: parsing the JSON afterwards builds Python objects that can take several times the decoded size, and is not covered by it. The compressed bytes are bounded as well (the limit plus an eighth plus 128 KiB), a gzip or deflate answer must be complete, a gzip answer may have at most 16 members, a `2xx` answer nested deeper than 128 levels is handled as not JSON before it is parsed, and bytes after the end of the compressed stream are refused. Other content codings, stacked codings and corrupt compressed data are refused. After 5 oversized fetch answers in a row a turn is no longer polled until the limit is raised and the broker restarts.
- Tool declarations are limited to 64 nesting levels each and 262,144 bytes in total.

Data at rest

- SQLite runs with `secure_delete` on. After a purge the broker records a pending checkpoint and runs `wal_checkpoint(TRUNCATE)`. Another connection (a reader, a backup, the `sqlite3` shell) can block it; the checkpoint then stays pending and is retried at every start and every 30 s while the broker runs, whether or not `BROKER_RETENTION_DAYS` is set, with a warning while it is blocked. Until one succeeds, purged content may remain in the database files; it leaves them within about 30 s after the blocking connection ends.
- A backup holds whatever the database held when it was taken. Take it as [docs/operations.md](docs/operations.md#backup-and-restore) describes: a plain copy of the main file alone can miss committed rows that are still in the `-wal` file.

Build

- The build backend is pinned (`hatchling==1.33.0`) with its build dependencies in `[tool.uv] build-constraint-dependencies` (`editables==0.6` included, for hatchling's editable hook), recorded in `uv.lock`. A CI step installs that constraint set and fails when any requirement of the pinned backend, its hooks included, is not pinned there. CI pins uv 0.13.0 with a required checksum and runs with `--locked`, the image build uses `uv sync --locked`, base images are pinned by digest and CI actions by commit SHA. Limit: build dependencies are pinned by version, not by file hash.
