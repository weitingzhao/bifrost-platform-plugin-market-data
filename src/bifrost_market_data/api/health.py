"""Health endpoint with optional PostgreSQL connectivity probe."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter

from bifrost_market_data.api.deps import (
    recheck_schema_guard,
    startup_error,
    startup_ok,
    write_token_expected,
)

router = APIRouter(tags=["health"])

_DB_PROBE_TIMEOUT_SEC = 2.0


def _probe_db() -> str:
    """Return 'ok' or 'unreachable' after a short SELECT 1 probe."""
    try:
        import psycopg

        from bifrost_market_data.config import load_config, postgres_connect_kwargs

        kw = postgres_connect_kwargs(load_config())
        kw = {**kw, "connect_timeout": int(_DB_PROBE_TIMEOUT_SEC)}
        with psycopg.connect(**kw) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()
        return "ok"
    except Exception:
        return "unreachable"


@router.get("/health")
def health() -> dict[str, Any]:
    """Process health plus DB probe.

    Always HTTP 200 so liveness stays up; readiness consumers should check
    ``status`` / ``db`` / ``startup_ok`` in the body.
    """
    db = _probe_db()
    if db == "ok":
        # The database answers now. If the startup guard never could reach it,
        # ask again behind this response instead of staying degraded for life.
        recheck_schema_guard()
    guard_ok = startup_ok()
    status = "ok" if db == "ok" and guard_ok else "degraded"
    return {
        "status": status,
        "service": "market-data-api",
        "db": db,
        "startup_ok": guard_ok,
        "startup_error": startup_error(),
        # Whether write routes check a token ("armed") or let any caller
        # through ("open", no MARKET_DATA_WRITE_TOKEN). Never the token.
        "write_auth": "armed" if write_token_expected() else "open",
    }
