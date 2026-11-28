"""Bearer token check for the broker API."""

from __future__ import annotations

import hmac

from fastapi import HTTPException, Request, status

UNAUTHORIZED_DETAIL = "missing or invalid bearer token"


def token_ok(header: str, expected: str) -> bool:
    """True when ``header`` is ``Bearer <expected>``, compared in constant time."""
    scheme, _, supplied = header.partition(" ")
    return scheme.lower() == "bearer" and hmac.compare_digest(
        supplied.strip().encode(), expected.encode()
    )


def check_bearer(request: Request) -> None:
    """FastAPI dependency: require ``Authorization: Bearer <BROKER_API_TOKEN>``.

    ``RequestGuard`` already enforces this before any body is read; the
    dependency keeps each protected route safe on its own.
    """
    expected: str = request.app.state.settings.api_token.get_secret_value()
    if not token_ok(request.headers.get("authorization", ""), expected):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=UNAUTHORIZED_DETAIL,
            headers={"WWW-Authenticate": "Bearer"},
        )
