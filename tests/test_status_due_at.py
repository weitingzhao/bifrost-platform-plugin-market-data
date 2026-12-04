"""/market/status freshness items carry due_at and late (TD-590).

Origin: TD-590 (2026-11-23) — the console's Market data tile could not tell a
feed past its deadline from one not yet due, so both showed as warn.
"""

from __future__ import annotations

from datetime import date, datetime, timezone

from bifrost_market_data.api.status_ext import annotate_due
from bifrost_market_data.session import deadline

SESSION = date(2026, 12, 2)  # a Wednesday; close 21:00 UTC


def _item(dim: str) -> dict:
    return {"dimension": dim, "status": "ok"}


def test_not_yet_due_is_not_late() -> None:
    items = [_item("option_snapshot")]  # contract: close + 2h
    now = datetime(2026, 12, 2, 22, 0, tzinfo=timezone.utc)
    annotate_due(items, [None], session=SESSION, now=now)
    assert items[0]["due_at"] == deadline(SESSION, 2.0).isoformat()
    assert items[0]["late"] is False


def test_past_due_without_a_run_since_close_is_late() -> None:
    items = [_item("option_snapshot")]
    now = datetime(2026, 12, 3, 1, 0, tzinfo=timezone.utc)
    before_close = datetime(2026, 12, 2, 15, 0, tzinfo=timezone.utc)
    annotate_due(items, [before_close], session=SESSION, now=now)
    assert items[0]["late"] is True


def test_run_after_close_is_not_late() -> None:
    # Control for the case above: same clock, a run after the close.
    items = [_item("option_snapshot")]
    now = datetime(2026, 12, 3, 1, 0, tzinfo=timezone.utc)
    after_close = datetime(2026, 12, 2, 21, 30)  # naive reads as UTC
    annotate_due(items, [after_close], session=SESSION, now=now)
    assert items[0]["late"] is False


def test_dimension_without_contract_gets_nulls() -> None:
    items = [_item("no-such-dimension")]
    now = datetime(2026, 12, 3, 1, 0, tzinfo=timezone.utc)
    annotate_due(items, [None], session=SESSION, now=now)
    assert items[0]["due_at"] is None
    assert items[0]["late"] is None
