"""FastAPI app factory. The lifespan starts the poller, the webhook dispatcher, the
pending checkpoint task and, when retention is on, the purge task.

Run with: ``uvicorn deferred_broker.app:create_app --factory --workers 1``. The
broker must run as one process: SQLite and the per-job locks are process-local.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, Callable

import httpx
from fastapi import FastAPI

from deferred_broker import __version__, api, inbound
from deferred_broker.config import Settings
from deferred_broker.guard import RequestGuard, TrustedHosts
from deferred_broker.logging import get_logger, register_secrets, setup_logging
from deferred_broker.poller import Poller
from deferred_broker.pricing import PriceTable
from deferred_broker.providers.base import Provider
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.providers.google import AdcToken, GoogleProvider, StaticToken, TokenSource
from deferred_broker.providers.openai import OpenAIProvider
from deferred_broker.retention import Checkpointer, Retention
from deferred_broker.ssrf import Resolver, SubmitResolver, system_resolver, vetted_client
from deferred_broker.store import Store, UnsupportedDatabase, check_database
from deferred_broker.webhooks import WebhookQueue

log = get_logger(__name__)


def build_providers(settings: Settings) -> dict[str, Provider]:
    providers: dict[str, Provider] = {}
    if settings.fake_enabled:
        providers["fake"] = FakeProvider(speed=settings.fake_speed)
    if settings.openai_api_key is not None:
        providers["openai"] = OpenAIProvider(
            settings.openai_api_key, max_response_bytes=settings.vendor_max_response_bytes
        )
    if settings.google_enabled and settings.google_project_id is not None:
        tokens: TokenSource = (
            StaticToken(settings.google_access_token)
            if settings.google_access_token is not None
            else AdcToken()
        )
        providers["google"] = GoogleProvider(
            settings.google_project_id,
            tokens,
            max_response_bytes=settings.vendor_max_response_bytes,
        )
    return providers


def create_app(
    settings: Settings | None = None,
    *,
    providers: dict[str, Provider] | None = None,
    webhook_client: httpx.AsyncClient | None = None,
    resolver: Resolver = system_resolver,
    clock: Callable[[], float] = time.time,
    background: bool = True,
    configure_logging: bool = True,
) -> FastAPI:
    settings = settings or Settings.from_env()
    register_secrets(settings.secret_values())
    if configure_logging:
        setup_logging(settings.log_level)
    # Validated before the app exists: an invalid price file stops the startup with the
    # problem in the message (PriceFileError), so the broker never runs on wrong prices.
    prices = PriceTable.load(settings.price_file)
    log.info("prices loaded", extra=prices.summary())
    # Also before the app exists, read-only: a database this release does not open (a
    # pre-release schema, an unknown version, tables without a version) stops the
    # start with one log line and exit status 1, before anything serves, and the file
    # keeps every byte. The Store checks again when it opens the database.
    try:
        check_database(settings.db_path)
    except UnsupportedDatabase as exc:
        log.error(str(exc))
        raise SystemExit(1) from None

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if settings.webhook_allow_private:
            log.warning(
                "BROKER_WEBHOOK_ALLOW_PRIVATE=true: webhooks may reach private and loopback "
                "addresses. Use this for local tests only."
            )
        if settings.webhook_allow_http:
            log.warning("BROKER_WEBHOOK_ALLOW_HTTP=true: webhooks may be sent without TLS.")
        # Loaded before the store: the savings ledger prices each turn when it finishes.
        app.state.prices = prices
        store = Store(settings.db_path, prices=app.state.prices)
        active = providers if providers is not None else build_providers(settings)
        client = webhook_client or vetted_client(settings, resolver)
        webhooks = WebhookQueue(store, settings, client, clock=clock)
        poller = Poller(store, active, settings, webhooks, clock=clock)
        # Jobs whose per-job lock is held or waited for (a continue or cancel in flight or
        # queued) are skipped. is_held alone misses a waiter between a release and its turn.
        retention = Retention(store, settings, clock=clock, skip=poller.locks.is_busy)
        app.state.settings = settings
        app.state.store = store
        app.state.providers = active
        app.state.poller = poller
        app.state.webhooks = webhooks
        app.state.retention = retention
        checkpointer = Checkpointer(store)
        app.state.checkpointer = checkpointer
        # Submit-time lookups are bounded; deliveries resolve again at connect time
        # inside their own total limit (BROKER_WEBHOOK_TIMEOUT_SECONDS).
        app.state.resolver = SubmitResolver(
            resolver, settings.webhook_dns_timeout_seconds, settings.webhook_dns_concurrency
        )
        app.state.clock = clock
        # One process owns the database, so a job still in submitting lost its submit.
        poller.fail_stale_submits()
        # Defensive: this release writes a finished turn and its job in one transaction,
        # so only a write outside the broker leaves a job active with its newest vendor
        # turn finished. Such a job is repaired here and counted in a warning.
        poller.reconcile()
        # Inbound poll requests are stored with their turn: one that a write before the
        # stop pushed back is due again now.
        poller.restore_poll_requests()
        # Erased content (a purge) leaves the database files only when a checkpoint
        # succeeds. One left pending by a stop or a blocking reader is tried now, whether
        # retention is on or not; the checkpoint task retries it.
        try:
            checkpointer.service()
        except Exception:
            log.exception("startup checkpoint error")
        # Turns stopped for an answer over BROKER_VENDOR_MAX_RESPONSE_BYTES are polled
        # again when the limit was raised for this start.
        poller.resume_oversize_stops()
        log.info(
            "broker started",
            extra={
                "providers": sorted(active),
                "webhook_endpoints": len(settings.webhook_endpoints),
            },
        )
        tasks: list[asyncio.Task[None]] = []
        if background:
            tasks = [
                asyncio.create_task(poller.run(), name="poller"),
                asyncio.create_task(webhooks.run(), name="webhooks"),
                # Not tied to retention: a purge's pending checkpoint outlives a restart
                # with retention off.
                asyncio.create_task(checkpointer.run(), name="checkpoint"),
            ]
            if retention.enabled:
                tasks.append(asyncio.create_task(retention.run(), name="retention"))
        try:
            yield
        finally:
            for task in tasks:
                task.cancel()
            for task in tasks:
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            # Poller.run cancels its fetch tasks on exit; this also covers a run_once
            # pass still in flight, before the providers and the store close.
            await poller.aclose()
            for provider in active.values():
                await provider.aclose()
            await client.aclose()
            store.close()

    app = FastAPI(
        title="deferred-broker",
        version=__version__,
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
        openapi_url="/openapi.json",
        # A slash redirect builds an absolute Location from the request's Host header,
        # which the client controls. No route needs one.
        redirect_slashes=False,
    )
    app.add_middleware(RequestGuard, settings=settings)
    if settings.trusted_hosts is not None:
        # Added last, so it runs first: a foreign Host gets 400 before anything else,
        # except on GET and HEAD /health (see guard.TrustedHosts).
        app.add_middleware(TrustedHosts, allowed_hosts=list(settings.trusted_hosts))
    app.include_router(api.public)
    app.include_router(api.router)
    app.include_router(inbound.router)
    return app
