"""Rows from a DB-API cursor as plain tuples, whatever row factory the connection uses."""

from __future__ import annotations

from typing import Any


def tuple_rows(cur: Any) -> list[tuple[Any, ...]]:
    """``cur.fetchall()`` as tuples; dict rows keep their column order. No cursor rows: ``[]``."""
    fetched = cur.fetchall() if hasattr(cur, "fetchall") else []
    return [tuple(r.values()) if hasattr(r, "values") else tuple(r) for r in fetched or []]
