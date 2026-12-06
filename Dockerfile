# syntax=docker/dockerfile:1

# Base images pinned by digest (read from the registries on 2026-11-29).
# python:3.12-slim is Python 3.12.16 on Debian trixie. Update tag and digest together.

FROM python:3.15-slim@sha256:08a4c22c92b79ec821a7ad49768480039ee5b7accac3955228e75366e30abc8e AS build
COPY --from=ghcr.io/astral-sh/uv:0.13.0@sha256:cdc6093146eb3ff6a40107b38f008b789e050e77ad87865e381d9917da55a168 /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never
WORKDIR /app
COPY pyproject.toml uv.lock README.md LICENSE ./
# --locked: refuse a uv.lock that is out of date with pyproject.toml. The project is
# built with the backend pinned in [build-system] and [tool.uv]
# build-constraint-dependencies, which only that backend and its dependencies may be
# downloaded for.
RUN uv sync --locked --no-dev --extra google --no-install-project
COPY src ./src
RUN uv sync --locked --no-dev --extra google --no-editable

FROM python:3.15-slim@sha256:08a4c22c92b79ec821a7ad49768480039ee5b7accac3955228e75366e30abc8e
# The pinned base can lag Debian security fixes, so the build applies them here. The
# trade-off: two builds at different times are no longer identical, because each takes
# the Debian packages current at its build time. Only the runtime stage needs this; the
# build stage contributes nothing but /app/.venv.
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get upgrade -y --no-install-recommends \
    && rm -rf /var/lib/apt/lists/*
RUN groupadd --gid 10001 broker \
    && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin broker \
    && mkdir /data \
    && chown 10001:10001 /data
COPY --from=build /app/.venv /app/.venv
ENV PATH=/app/.venv/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    BROKER_DB_PATH=/data/broker.db
USER 10001
VOLUME ["/data"]
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["python", "-c", "import sys, urllib.request; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/health', timeout=3).status == 200 else 1)"]
# One worker: SQLite and the per-job locks are process-local (see docs/limits.md).
# Admission limit: once 256 connections are open or 256 requests are in progress,
# uvicorn answers each further request with 503 instead of running it. Idle keep-alive
# connections close after 5 s (the uvicorn default, kept explicit), so they do not hold
# the limit for long. Override the command to change either value.
CMD ["uvicorn", "deferred_broker.app:create_app", "--factory", "--workers", "1", "--host", "0.0.0.0", "--port", "8080", "--no-server-header", "--limit-concurrency", "256", "--timeout-keep-alive", "5"]
