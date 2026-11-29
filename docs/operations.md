# Operations

How to run deferred-broker in production: deployment, health, the database version rule, backup and restore, retention and logs. Configuration is in [Configuration](configuration.md).

## Deploy

The supported deployment is the container image built from the `Dockerfile`, run as one container per database volume.

```sh
printf 'BROKER_API_TOKEN=%s\n' "$(openssl rand -hex 32)" > .env
# Add OPENAI_API_KEY, the Google settings, BROKER_WEBHOOK_ENDPOINTS and so on as needed,
# and set BROKER_FAKE_ENABLED=false for production.
docker compose up -d --build
curl -fsS http://127.0.0.1:8080/health
```

- `compose.yaml` binds the port to `127.0.0.1` only. Put a TLS reverse proxy in front to expose it, and enforce the Host header there (optionally also with `BROKER_TRUSTED_HOSTS`).
- The image runs as uid 10001 and keeps its data in the `/data` volume (`BROKER_DB_PATH=/data/broker.db`). `compose.yaml` adds a read-only root filesystem, a `tmpfs` for `/tmp`, all capabilities dropped and `no-new-privileges`; set the same when you run the image another way.
- Base images are pinned by digest in the `Dockerfile`, and the image is built with `uv sync --locked`.
- The runtime stage runs `apt-get upgrade` at build time, because the pinned base can lag Debian security fixes. Each build therefore takes the Debian packages current at that moment, so two builds at different times are not identical. Rebuild the image to pick up later Debian security fixes; the CI image scan fails on a HIGH or CRITICAL finding that has a fix.

Run exactly one broker process (one uvicorn worker, one container) per database file. SQLite and the per-job locks that serialise continue, cancel and polling are process-local, so a second worker or replica would race on the same jobs. Do not scale the compose service.

Without the image:

```sh
uv sync --locked
BROKER_API_TOKEN=$(openssl rand -hex 32) uv run --locked uvicorn deferred_broker.app:create_app \
  --factory --workers 1 --port 8080 --limit-concurrency 256
```

The image starts uvicorn with `--limit-concurrency 256` and `--timeout-keep-alive 5`. At 256 open connections or requests in progress, uvicorn answers further requests with its own `503` without running the app; the connection is still accepted, so this is not a cap on accepted sockets. There is no environment variable for it: override the command to change it, and keep `--limit-concurrency` in your own uvicorn command (as in the command above) or set an equivalent limit on the proxy when you run without the image. Under sustained saturation the image healthcheck can get `503` too; with `--interval=30s --retries=3` Docker marks the container unhealthy after about 90 s. Compose `restart: unless-stopped` does not restart an unhealthy container; an orchestrator may.

## Health

`GET /health` and `HEAD /health` need no token and return counts and ages only; the fields are in the [API reference](api.md#health-get-health-and-head-health). `503` means the database is unreachable, a count query failed, or the poll dispatcher has not completed a scan for longer than max(60 s, 10 x `BROKER_POLL_SCAN_SECONDS`). The image healthcheck calls `http://127.0.0.1:8080/health` every 30 s and marks the container unhealthy after 3 failures.

Watch these in monitoring:

- `poller.last_scan_age_seconds` growing: the dispatcher is stuck.
- `poller.overdue` and `poller.oldest_overdue_seconds`: turns past their vendor target plus `BROKER_OVERDUE_GRACE_SECONDS`.
- `poller.webhook_queue` growing: receivers are down or slow.
- Warnings in the logs: `retention checkpoint blocked ...` and `pending checkpoint blocked ...` (another connection holds the database), and the startup warning `jobs whose turn had finished were still active; state mirrored`, which means something other than this broker wrote to the database.

## Database version

The broker opens an empty database, which it creates at schema version 10 in one step, or a database at schema version 10 whose every table, column, index, trigger and view is exactly those of this release; SQLite's own statistics tables from `ANALYZE` (`sqlite_stat1` to `sqlite_stat4`) are the only exception. A different shape is refused the same way and left unchanged. A symbolic link is followed and the database is checked where it lives, its `-wal` file included. Any other database is refused at start with one log line and exit status 1, and the file is left unchanged (`src/deferred_broker/store.py` `check_database`, called from `app.py` `create_app` before the app exists):

- a database with schema version 1 to 9, from the pre-release 1.1, 1.2 and earlier 1.3 builds: "This release does not upgrade pre-release databases";
- a database with tables but no schema version: "this broker did not create it";
- a database with a version this release does not know: "Run the release that wrote it, or start with a fresh database".

There is no upgrade path from pre-release builds. Start with a fresh database: a new `BROKER_DB_PATH`, or a new, empty volume (for example another volume name in `compose.yaml`). Keep the old file or volume for as long as you need its history; the broker never changes it. Jobs still running on the vendor side under the old database are not tracked by the new one; check the vendor console for them.

## Backup and restore

SQLite runs in WAL mode, so a plain copy of the main database file can miss committed rows that are still in the `-wal` file. Take a backup in one of two ways:

- Stop the broker and copy the database file together with its `-wal` and `-shm` files if present.
- Take an online backup with SQLite's backup API, for example inside the container (adjust the path to `BROKER_DB_PATH`):

  ```sh
  docker compose exec broker python -c "import sqlite3; s = sqlite3.connect('/data/broker.db'); d = sqlite3.connect('/data/broker-backup.db'); s.backup(d); d.close(); s.close()"
  ```

Before you rely on the copy, check it with `PRAGMA integrity_check` and check that its latest job and turn match the live database. A backup holds whatever the database held at that moment, also content that a later purge erases from the live files, so protect backups like the live database. An open backup connection can block the pending checkpoint for as long as it runs (see [Retention](#retention)).

To restore, stop the broker, put the backup in place of the database file (remove nothing: move the current file and its `-wal` and `-shm` files aside first), and start the broker. The backup must be at schema version 10 (see [Database version](#database-version)). On start the broker fails every turn still in `submitting` (outcome unknown) and polls every active turn again, so turns that finished at the vendor after the backup was taken are read again from the vendor, as long as the vendor still holds them (OpenAI stored responses: 30 days by default; Google interactions: 7 days). Work submitted after the backup was taken is not in the restored database; check the vendor console for it.

## Retention

Off by default: without `BROKER_RETENTION_DAYS` nothing is ever deleted. With it set, a background task deletes finished jobs (`completed`, `failed`, `cancelled`, `incomplete`) whose last update is older than the retention period, oldest first within each of those states, together with their turns (instructions, metadata, `tools`, `vendor_options`, outputs, tool calls, usage) and webhook delivery records. It runs about 30 seconds after startup and then every `BROKER_PURGE_INTERVAL_SECONDS`, in batches of `BROKER_PURGE_BATCH` jobs, one transaction per batch on the event loop with a short pause between batches.

Kept, however old:

- jobs in `submitting`, `queued`, `in_progress`, `cancelling`, `requires_action` or `requires_continuation`;
- a finished job with a pending webhook delivery, until it is delivered or given up;
- a `completed` job with a follow-up turn in flight, and any job whose continue or cancel is running at that moment;
- a job with a turn whose ledger flag and stored charge disagree, which the log reports as "job not purged: a turn's ledger flag and stored charge disagree; reconcile the database" (the turns table enforces that a turn is ledgered exactly when it holds the ledger's charge, so only a change outside the broker leads there);
- the savings ledger, so `/savings` is the same before and after a purge.

After a purge, `GET /jobs/{id}` gives `404` and the job's `Idempotency-Key` can be used again: a retry with that key creates a new job. `PRAGMA secure_delete` is on, so deleted rows are overwritten in the database file. Each delete batch also records a pending checkpoint in the database, in the same transaction, and every sweep while one is pending, also a sweep that deletes nothing, runs `wal_checkpoint(TRUNCATE)`, so the deleted content is not left in the `-wal` file either. The checkpoint never waits for another connection: when one blocks it (a reader holding a snapshot, a backup, the `sqlite3` shell), the broker logs the warning "retention checkpoint blocked by another database connection; purged content may remain in the database files until a later sweep". Independent of retention, the broker also tries a pending checkpoint at every start and every 30 s while it runs, whether or not `BROKER_RETENTION_DAYS` is set, until `wal_checkpoint(TRUNCATE)` succeeds. A blocked attempt logs the warning "pending checkpoint blocked by another database connection; purged content may remain in the database files until a later attempt", and success logs "pending checkpoint done". Erased content therefore leaves the files within about 30 s after the blocking connection ends. The database file does not shrink; SQLite reuses the freed pages. The idempotency window of a job therefore ends with its retention.

## Logs

Logs are JSON lines on stdout, also for `uvicorn` and `uvicorn.access`, at `BROKER_LOG_LEVEL`. A filter redacts every configured secret, bearer values, `Authorization`, `x-goog-api-key` and `api-key` values and known key shapes from every record (`src/deferred_broker/logging.py`). Startup logs `prices loaded` (versions and counts, no prices) and `broker started` (enabled providers and the number of webhook endpoints, no keys).
