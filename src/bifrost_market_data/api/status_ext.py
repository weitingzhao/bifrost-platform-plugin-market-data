"""Extended plugin status under ``/market/status`` (Wave 5-B)."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter

from bifrost_market_data.api.deps import connect_db, polygon_key_configured, table_exists
from bifrost_market_data.api.health import _probe_db
from bifrost_market_data.contracts import deadline_for_dimension
from bifrost_market_data.session import deadline, is_late, resolve_session, session_close

router = APIRouter(tags=["status"])


def _as_utc(value: Any) -> datetime | None:
    if not isinstance(value, datetime):
        return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def annotate_due(
    items: list[dict[str, Any]],
    rows_last: list[Any],
    *,
    session: Any,
    now: datetime,
    deadline_hours: Any = deadline_for_dimension,
) -> None:
    """Add ``due_at`` and ``late`` to each freshness item (TD-590).

    ``due_at`` is when the dimension should hold ``session``: the session close
    plus its contract deadline, the same source the doctor and the quality gate
    use. ``late`` is true once ``due_at`` has passed with no run since the close.
    A dimension no contract names gets ``due_at: null`` and ``late: null``.
    """
    for item, last in zip(items, rows_last):
        hours = deadline_hours(str(item.get("dimension") or ""))
        if hours is None:
            item["due_at"] = None
            item["late"] = None
            continue
        item["due_at"] = deadline(session, hours).isoformat()
        item["late"] = is_late(_as_utc(last), session, hours, now)


def query_status_summary(conn: Any) -> dict[str, Any]:
    db = _probe_db()
    freshness: list[dict[str, Any]] = []
    last_runs: list[Any] = []
    session_day: Any = None
    if table_exists(conn, "ops_jobs", "ingest_freshness"):
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT dimension, last_run_at, status, rows_written
                    FROM ops_jobs.ingest_freshness
                    ORDER BY last_run_at DESC NULLS LAST
                    LIMIT 20
                    """
                )
                for row in cur.fetchall() or []:
                    last_runs.append(row[1])
                    freshness.append(
                        {
                            "dimension": row[0],
                            "last_run_at": row[1].isoformat() if hasattr(row[1], "isoformat") else row[1],
                            "status": row[2],
                            "rows_written": row[3],
                        }
                    )
        except Exception:
            freshness = []
            last_runs = []
    if freshness:
        try:
            now = datetime.now(timezone.utc)
            session_day, _ = resolve_session(conn, now)
            annotate_due(freshness, last_runs, session=session_day, now=now)
        except Exception:
            session_day = None
    return {
        "ok": db == "ok",
        "service": "market-data-api",
        "db": db,
        "polygon_configured": polygon_key_configured(),
        "freshness_summary": freshness,
        "session": session_day.isoformat() if hasattr(session_day, "isoformat") else None,
        # When that session closed: a run before it was the previous session's, whatever its UTC date (TD-590).
        "session_close": session_close(session_day).isoformat() if session_day is not None else None,
    }


@router.get("/status")
def market_status() -> dict[str, Any]:
    """Plugin status: service health, DB probe, Polygon key flag, freshness summary."""
    try:
        conn = connect_db(timeout=2)
    except Exception:
        return {
            "ok": False,
            "service": "market-data-api",
            "db": "unreachable",
            "polygon_configured": polygon_key_configured(),
            "freshness_summary": [],
            "session": None,
            "session_close": None,
        }
    try:
        return query_status_summary(conn)
    finally:
        conn.close()


_connect = connect_db
