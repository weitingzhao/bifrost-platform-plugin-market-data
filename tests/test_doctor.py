"""Doctor: findings for the session the tables should hold, and heal executes them."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Any

import pytest

from bifrost_market_data import doctor as doc

SESSION = date(2026, 9, 4)  # Friday
NOW = datetime(2026, 9, 5, 12, 0, tzinfo=timezone.utc)  # Saturday noon UTC


class _Cur:
    def __init__(self, parent: "_Conn") -> None:
        self.parent = parent
        self._rows: list[Any] = []

    def execute(self, query: str, params: Any = None) -> None:
        q = " ".join(query.lower().split())
        self.parent.statements.append((q, params))
        d = self.parent.data
        # The option tables are now asked twice with different symbol lists —
        # a ratio for the whole chains, presence for the windowed tiers — so the
        # fake has to honour ``ANY(%s)`` the way PG does, or both reads return
        # the same rows and the split is untestable.
        scope: set[str] | None = None
        if isinstance(params, (list, tuple)) and params and isinstance(params[0], (list, tuple)):
            scope = {str(x).strip().upper() for x in params[0]}

        def _scoped(key: str) -> list[Any]:
            return [(u, n) for u, n in d.get(key, {}).items() if scope is None or u in scope]

        if "between 50 and 220" in q and "count(distinct" in q:
            self._rows = d.get('long_breadth', [(day, len(UNIVERSE)) for day in SESSIONS])
        elif "from research.option_universe" in q:
            self._rows = list(d.get("universe", []))
        elif "/* doctor: slot-evidence */" in q:
            # (kind, mode, expired, dated, last) — the policed slots' own jobs
            # still on the queue.
            self._rows = list(d.get("slot_jobs", []))
        elif "from raw_market.option_contract" in q:
            self._rows = _scoped("live")
        elif "/* doctor: degraded-snapshot */" in q:
            # (underlying, snapshot_ts, iv_rows, iv_median) per session. The
            # fixture gives one row-count and IV per name per session; absent
            # names simply have no rows, as in the table.
            anchors = params[1] if isinstance(params, (list, tuple)) and len(params) > 1 else []
            self._rows = [
                (u, ts, n, iv)
                for ts in anchors
                for u, n, iv in d.get("iv_by_session", {}).get(ts.date().isoformat(), [])
                if scope is None or u in scope
            ]
        elif "/* doctor: chain-spot */" in q:
            # (underlying, underlying_price, underlying_price_source), one per
            # name, as the per-underlying lateral hands it back. A name absent
            # from the fixture has no snapshot row at the anchor and so no row here.
            # An optional fifth element is the session's snapshot volume.
            self._rows = [
                tuple(r) + (None,) * (5 - len(r))
                for r in d.get("chain_spot", [])
                if scope is None or r[0] in scope
            ]
        elif "from raw_market.option_snapshot" in q:
            self._rows = _scoped("snapshot")
        elif "from raw_market.option_open_interest" in q:
            self._rows = _scoped("oi")
        elif "from raw_market.stock_daily" in q and "distinct symbol" in q:
            self._rows = [{"symbol": s} for s in d.get("daily_watch", [])]
        elif "from raw_market.stock_daily" in q:
            self._rows = [{"count": d.get("daily", 0)}]
        elif "from raw_market.stock_snapshot" in q:
            self._rows = [{"count": d.get("snap_rows", 0)}]
        elif "/* doctor: session-baseline */" in q:
            table = "ratios" if "from raw_market.ratios" in q else "short_volume"
            self._rows = list(d.get("session_baseline", {}).get(table, []))
        elif "from raw_market.ratios" in q:
            # By date when the fixture says which dates it holds: the check asks
            # for a different date than the session it reports on.
            by_date = d.get("ratios_by_date")
            n = by_date.get(params[0], 0) if by_date is not None else d.get("ratios", 0)
            self._rows = [{"count": n}]
        elif "from raw_market.short_volume" in q:
            self._rows = [{"count": d.get("short_volume", 0)}]
        elif "from ops_jobs.ingest_freshness" in q:
            self._rows = list(d.get("freshness", []))
        elif "relpartbound" in q:
            self._rows = list(d.get("partitions", []))
        elif "from ops_jobs.queue_sample" in q:
            # The recorded failure counts, which outlive the job rows.
            self._rows = list(d.get("failed_samples", []))
        elif "status = 'failed'" in q and "group by kind" in q:
            self._rows = list(d.get("failed", []))
        elif "status = 'failed'" in q:
            self._rows = list(d.get("failed_jobs", []))
        elif "status = 'running'" in q:
            self._rows = [{"count": d.get("stuck", 0)}]
        else:
            self._rows = []

    def fetchall(self) -> list[Any]:
        return list(self._rows)

    def fetchone(self) -> Any:
        return self._rows[0] if self._rows else None

    def __enter__(self) -> "_Cur":
        return self

    def __exit__(self, *args: object) -> None:
        return None


class _Conn:
    def __init__(self, data: dict[str, Any]) -> None:
        self.data = data
        self.statements: list[tuple[str, Any]] = []

    def cursor(self) -> _Cur:
        return _Cur(self)

    def rollback(self) -> None:
        return None


UNIVERSE = ["AAPL", "MSFT", "NVDA", "SPY"]

#: SESSION and the five completed sessions before it. The calendar stub used to
#: answer ``[SESSION]`` whatever was asked, which was enough while every check
#: looked at one session; the degraded-chain check compares against a baseline,
#: and a one-day calendar left it permanently unable to ask its question.
SESSIONS = [
    date(2026, 8, 28),  # Friday
    date(2026, 8, 31),
    date(2026, 9, 1),
    date(2026, 9, 2),
    date(2026, 9, 3),
    SESSION,  # Friday 2026-09-04
]
BASELINE_SESSIONS = [d.isoformat() for d in SESSIONS[:-1]]


@pytest.fixture(autouse=True)
def _pin_universe(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(doc, "is_trading_day", lambda conn, d: d.weekday() < 5)
    monkeypatch.setattr(doc, "chain_session", lambda conn, now=None: SESSION)
    monkeypatch.setattr(
        doc, "fetch_completed_trading_days", lambda conn, n, as_of=None: SESSIONS[-int(n):]
    )
    monkeypatch.setattr(doc, "union_iv_radar_benchmarks", lambda syms, cfg=None: list(syms))
    monkeypatch.setattr(doc, "filter_optionable_underlyings", lambda conn, syms: list(syms))


#: The rows the doctor judges the policed slots by: their own, not the
#: dimension rows they share with sibling slots (TD-101).
POLICED_SLOT_ROWS = tuple(f"slot:{slot}" for slot in doc.POLICED_SLOTS)


def _fresh(hours: float) -> datetime:
    return NOW - timedelta(hours=hours)



def _steady_iv(
    *, rows: int = 400, iv: float = 0.45, today: dict[str, tuple[int, float]] | None = None
) -> dict[str, list[tuple[str, int, float]]]:
    """Every name the same shape every session, with named exceptions today."""
    out = {
        day: [(u, rows, iv) for u in UNIVERSE]
        for day in [*BASELINE_SESSIONS, SESSION.isoformat()]
    }
    if today:
        out[SESSION.isoformat()] = [
            (u, *today.get(u, (rows, iv))) for u in UNIVERSE  # type: ignore[misc]
        ]
    return out


def _healthy_data() -> dict[str, Any]:
    return {
        "live": {u: 1000 for u in UNIVERSE},
        "snapshot": {u: 1000 for u in UNIVERSE},
        "oi": {u: 1000 for u in UNIVERSE},
        "iv_by_session": _steady_iv(),
        "chain_spot": [(u, 100.0, "vendor", True) for u in UNIVERSE],
        "daily": 12496,
        "daily_watch": UNIVERSE,
        "snap_rows": 13157,
        "ratios": 5000,
        "short_volume": 15000,
        "freshness": [
            {"dimension": d, "last_run_at": _fresh(5)}
            for d in (
                "calendar",
                "ticker_sync",
                "option_contract",
                "dividends",
                "financials",
                *POLICED_SLOT_ROWS,
            )
        ],
    }


def test_healthy_session_has_no_prescriptions() -> None:
    conn = _Conn(_healthy_data())
    rep = doc.run_doctor(conn, now=NOW, watchlist=UNIVERSE)
    assert rep["session"] == SESSION.isoformat()
    assert rep["session_is_today"] is False
    assert rep["verdict"] == "healthy"
    assert rep["prescriptions"] == []
    assert {f["severity"] for f in rep["findings"]} == {"ok"}
    assert "option-trades" in rep["retired_slots"]
    # The Research gate reads this: EOD data fit for dbt, regardless of rotates.
    assert rep["eod_critical"]["verdict"] == "healthy"
    assert rep["eod_critical"]["findings"] == []


def test_partial_chain_coverage_is_a_finding_not_a_pass() -> None:
    """A session holding 40% of the live chain is broken, even though rows exist."""
    data = _healthy_data()
    data["snapshot"] = {"AAPL": 1000, "MSFT": 400, "NVDA": 300, "SPY": 350}
    data["oi"] = {"AAPL": 1000, "MSFT": 1000, "NVDA": 1000, "SPY": 700}
    data["daily"] = 12
    conn = _Conn(data)
    rep = doc.run_doctor(conn, now=NOW, watchlist=UNIVERSE)
    by_id = {f["id"]: f for f in rep["findings"]}
    snap = by_id[f"option_snapshot:{SESSION.isoformat()}"]
    assert snap["severity"] == "crit"  # 3 of 4 underlyings below 95%
    assert snap["actual"] == "51% (2050)"
    assert snap["missing_sample"] == ["NVDA", "SPY", "MSFT"]
    assert "Worst: NVDA 30%" in snap["detail"]
    assert snap["fix"] == {"action": "enqueue-slot", "slot": "eod-pipeline", "force": True, "date": "2026-09-04"}
    assert by_id[f"option_open_interest:{SESSION.isoformat()}"]["severity"] == "warn"  # 1 of 4
    # A contract listed after the session must not count against that session.
    contract_sql = next(q for q, _p in conn.statements if "option_contract" in q)
    assert "first_seen_at <" in contract_sql
    assert rep["eod_critical"]["verdict"] == "critical"
    assert "Option chain snapshot" in rep["eod_critical"]["detail"]
    assert by_id[f"stock_daily:{SESSION.isoformat()}"]["severity"] == "crit"
    assert rep["verdict"] == "critical"
    slots = [(p["action"], p["slot"]) for p in rep["prescriptions"]]
    # snapshot + OI share one eod-pipeline prescription
    assert slots.count(("enqueue-slot", "eod-pipeline")) == 1
    assert ("enqueue-slot", "universe-daily") in slots
    eod = next(p for p in rep["prescriptions"] if p["slot"] == "eod-pipeline")
    assert set(eod["finding_ids"]) == {f"option_snapshot:{SESSION.isoformat()}", f"option_open_interest:{SESSION.isoformat()}"}


def _rotate_ran(last_run: datetime, now: datetime) -> dict[str, Any]:
    """Every policed dimension fresh at ``now`` except financials, last written at ``last_run``."""
    data = _healthy_data()
    data["freshness"] = [
        {"dimension": d, "last_run_at": now - timedelta(hours=1)}
        for d in POLICED_SLOT_ROWS
        if d != "slot:fundamentals-rotate"
    ] + [{"dimension": "slot:fundamentals-rotate", "last_run_at": last_run}]
    return data


# The Saturday 03:00 UTC rotation is Friday's in New York; the Sunday and Monday
# 03:00 fires are Saturday's and Sunday's, and enqueue nothing.
_SAT_ROTATION = datetime(2026, 9, 19, 3, 3, tzinfo=timezone.utc)


def test_the_rotate_is_not_stale_over_a_weekend_it_does_not_run() -> None:
    """Monday afternoon, 62 hours after Saturday's rotation, is on schedule."""
    monday_afternoon = datetime(2026, 9, 21, 17, 30, tzinfo=timezone.utc)
    rep = doc.run_doctor(
        _Conn(_rotate_ran(_SAT_ROTATION, monday_afternoon)), now=monday_afternoon, watchlist=UNIVERSE
    )
    f = next(f for f in rep["findings"] if f["id"] == "stale:fundamentals-rotate")
    assert f["severity"] == "ok"
    assert f["actual"] == 14.5  # 62.45h less Saturday and Sunday
    assert "2 closed day(s)" in f["detail"]
    assert f["fix"] is None and f["auto_fixable"] is False


def test_the_rotate_is_stale_once_two_trading_days_go_missing() -> None:
    """Monday's and Tuesday's rotations never ran: that is late, weekend or not."""
    wednesday = datetime(2026, 9, 23, 3, 10, tzinfo=timezone.utc)
    rep = doc.run_doctor(_Conn(_rotate_ran(_SAT_ROTATION, wednesday)), now=wednesday, watchlist=UNIVERSE)
    f = next(f for f in rep["findings"] if f["id"] == "stale:fundamentals-rotate")
    assert f["severity"] == "warn"
    assert f["actual"] == 48.1
    assert f["fix"] == {"action": "enqueue-slot", "slot": "fundamentals-rotate", "force": True}


def test_stale_reference_slots_get_dateless_enqueue() -> None:
    data = _healthy_data()
    data["freshness"] = [{"dimension": "slot:calendar", "last_run_at": _fresh(80)}]  # others never written
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    stale = {f["slot"]: f for f in rep["findings"] if f["id"].startswith("stale:")}
    assert stale["calendar"]["severity"] == "warn"
    assert stale["calendar"]["actual"] == 80.0
    assert stale["option-refresh"]["actual"] is None
    assert stale["calendar"]["fix"] == {"action": "enqueue-slot", "slot": "calendar", "force": True}
    assert rep["verdict"] == "degraded"
    # Stale rotates must not block the Research batch — the session's EOD is fine.
    assert rep["eod_critical"]["verdict"] == "healthy"


def test_failed_jobs_prescribe_retry_unless_unentitled() -> None:
    data = _healthy_data()
    data["failed"] = [
        {"kind": "option_bars", "n": 3, "sample_error": "HTTP 500 upstream", "ids": [30, 20, 10]},
        {"kind": "option_trades", "n": 2, "sample_error": "403 NOT_AUTHORIZED: You are not entitled to this data", "ids": [5, 4]},
    ]
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    by_id = {f["id"]: f for f in rep["findings"]}
    assert by_id["failed:option_bars"]["fix"] == {"action": "retry-jobs", "kind": "option_bars", "job_ids": [30, 20, 10]}
    assert by_id["failed:option_bars"]["auto_fixable"] is True
    assert by_id["failed:option_trades"]["fix"] is None
    assert "plan does not cover" in by_id["failed:option_trades"]["detail"]
    assert [p for p in rep["prescriptions"] if p["action"] == "retry-jobs"][0]["job_ids"] == [30, 20, 10]


def test_workers_and_vendor_findings_are_informational() -> None:
    rep = doc.run_doctor(
        _Conn(_healthy_data()),
        now=NOW,
        watchlist=UNIVERSE,
        worker_health={
            "stocks": {"jobs_done": 5, "jobs_failed": 0, "last_claim_at": "x", "uptime_sec": 9, "loop_lag_sec": 0.2},
            "options": None,
        },
        vendor={"reachable": True, "status_code": 401, "detail": "vendor answered HTTP 401"},
    )
    by_id = {f["id"]: f for f in rep["findings"]}
    assert by_id["worker:stocks"]["severity"] == "ok"
    assert by_id["worker:options"]["severity"] == "crit"
    assert by_id["worker:options"]["fix"] == {"action": "rollout-restart", "deployment": "polygon-worker-options"}
    assert by_id["worker:options"]["auto_fixable"] is False
    assert by_id["vendor"]["severity"] == "warn"
    assert rep["prescriptions"] == []  # nothing the plugin can execute itself
    assert rep["verdict"] == "critical"
    # An unreachable worker pool is an ops problem, not a reason to fail dbt.
    assert rep["eod_critical"]["verdict"] == "healthy"


def test_session_is_today_after_eod_window_on_trading_day() -> None:
    conn = _Conn(_healthy_data())
    # Friday 20:00 New York = 00:00 UTC Saturday
    late = datetime(2026, 9, 5, 0, 0, tzinfo=timezone.utc)
    assert doc.resolve_session(conn, late) == (date(2026, 9, 4), True)
    # Friday 15:00 New York → last completed session (Thursday per the pinned helper → SESSION)
    early = datetime(2026, 9, 4, 19, 0, tzinfo=timezone.utc)
    assert doc.resolve_session(conn, early) == (SESSION, False)


def test_today_session_missing_fundamentals_is_not_yet_due() -> None:
    data = _healthy_data()
    data["ratios"] = 0
    data["short_volume"] = 0
    late = datetime(2026, 9, 5, 0, 0, tzinfo=timezone.utc)  # Fri 20:00 NY
    monkeypatch_session = date(2026, 9, 4)
    assert monkeypatch_session == SESSION
    rep = doc.run_doctor(_Conn(data), now=late, watchlist=UNIVERSE)
    f = next(x for x in rep["findings"] if x["id"].startswith("fundamentals_market:"))
    assert rep["session_is_today"] is True
    assert f["severity"] == "ok"
    assert f["fix"] is None
    assert f["auto_fixable"] is False
    assert "Not yet due" in f["detail"]
    assert "morning after" in f["detail"]


def test_heal_dry_run_lists_actions_without_touching_the_queue(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[Any] = []
    monkeypatch.setattr(doc, "enqueue_slot", lambda *a, **k: calls.append((a, k)) or {"enqueued": 1})
    report = {
        "session": "2026-09-04",
        "verdict": "critical",
        "prescriptions": [
            {"finding_ids": ["option_snapshot:2026-09-04"], "action": "enqueue-slot", "slot": "eod-pipeline", "force": True, "date": "2026-09-04"},
            {"finding_ids": ["failed:option_bars"], "action": "retry-jobs", "kind": "option_bars", "job_ids": [1]},
        ],
    }
    out = doc.heal(_Conn({}), report=report, dry_run=True)
    assert out["dry_run"] is True
    assert [a["result"] for a in out["actions"]] == ["dry_run", "dry_run"]
    assert calls == []


def test_heal_executes_selected_findings_only(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[Any] = []

    def fake_enqueue(conn: Any, slot: str, **kw: Any) -> dict[str, Any]:
        calls.append((slot, kw))
        return {"enqueued": 7, "deduped": 1, "target_date": kw["target_date"].isoformat()}

    monkeypatch.setattr(doc, "enqueue_slot", fake_enqueue)
    report = {
        "session": "2026-09-04",
        "verdict": "critical",
        "prescriptions": [
            {"finding_ids": ["option_snapshot:2026-09-04"], "action": "enqueue-slot", "slot": "eod-pipeline", "force": True, "date": "2026-09-04"},
            {"finding_ids": ["stale:calendar"], "action": "enqueue-slot", "slot": "calendar", "force": True},
        ],
    }
    out = doc.heal(_Conn({}), report=report, finding_ids=["option_snapshot:2026-09-04"], scheduler_cfg={"x": 1})
    assert len(out["actions"]) == 1
    assert out["actions"][0]["result"]["enqueued"] == 7
    assert out["enqueued"] == 7
    assert calls == [("eod-pipeline", {"target_date": date(2026, 9, 4), "scheduler_cfg": {"x": 1}, "force": True})]


def test_heal_retries_failed_jobs_with_original_payload(monkeypatch: pytest.MonkeyPatch) -> None:
    specs_seen: list[Any] = []

    def fake_bulk(conn: Any, specs: Any) -> list[int | None]:
        specs_seen.extend(specs)
        return [1, None]

    monkeypatch.setattr(doc, "insert_jobs_bulk", fake_bulk)
    conn = _Conn({"failed_jobs": [
        {"kind": "option_bars", "payload": {"ticker": "O:X"}, "priority": 2},
        {"kind": "option_bars", "payload": '{"ticker": "O:Y"}', "priority": 0},
    ]})
    report = {"prescriptions": [{"finding_ids": ["failed:option_bars"], "action": "retry-jobs", "kind": "option_bars", "job_ids": [10, 11]}]}
    out = doc.heal(conn, report=report)
    assert out["actions"][0]["result"] == {"enqueued": 1, "deduped": 1}
    assert specs_seen == [("option_bars", {"ticker": "O:X"}, 2, 3), ("option_bars", {"ticker": "O:Y"}, 0, 3)]


def test_heal_reports_action_errors_and_continues(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*a: Any, **k: Any) -> dict[str, Any]:
        raise RuntimeError("db down")

    monkeypatch.setattr(doc, "enqueue_slot", boom)
    report = {"prescriptions": [
        {"finding_ids": ["a"], "action": "enqueue-slot", "slot": "calendar", "force": True},
        {"finding_ids": ["b"], "action": "rollout-restart", "deployment": "polygon-worker-options"},
    ]}
    out = doc.heal(_Conn({}), report=report)
    assert out["actions"][0]["result"] == "error: db down"
    assert out["actions"][1]["result"] == "not executable by the plugin"


def test_doctor_routes_are_registered() -> None:
    from bifrost_market_data.api.app import create_app

    # From the schema, not from ``app.routes``: since FastAPI 0.116 an included
    # router sits there as one lazy object with no ``path`` of its own.
    paths = set(create_app().openapi()["paths"])
    assert "/market/doctor" in paths
    assert "/market/doctor/heal" in paths


def test_lost_session_is_reported_as_lost_not_pending(monkeypatch: pytest.MonkeyPatch) -> None:
    """Once the chain moved on, a gap is not something Fix can repair."""
    monkeypatch.setattr(doc, "chain_session", lambda conn, now=None: date(2026, 9, 8))
    data = _healthy_data()
    data["snapshot"] = {"AAPL": 1000, "MSFT": 10, "NVDA": 10, "SPY": 10}
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    snap = next(f for f in rep["findings"] if f["id"].startswith("option_snapshot:"))
    assert snap["severity"] == "crit"
    assert snap["auto_fixable"] is False
    assert snap["fix"] is None
    assert "lost, not pending" in snap["detail"]
    assert not [p for p in rep["prescriptions"] if p.get("slot") == "eod-pipeline"]


def test_a_normal_vendor_shortfall_is_not_an_alarm() -> None:
    """The vendor returns ~95% of the catalogue; that must read as healthy."""
    data = _healthy_data()
    data["snapshot"] = {u: 940 for u in UNIVERSE}
    data["oi"] = {u: 940 for u in UNIVERSE}
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    snap = next(f for f in rep["findings"] if f["id"].startswith("option_snapshot:"))
    assert snap["severity"] == "ok"
    assert rep["eod_critical"]["verdict"] == "healthy"


def test_a_saturated_pool_reads_as_busy_not_dead() -> None:
    """A backfill holds the worker loop; that is degraded, not a dead pod."""
    rep = doc.run_doctor(
        _Conn(_healthy_data()),
        now=NOW,
        watchlist=UNIVERSE,
        worker_health={
            "stocks": {"jobs_done": 900, "jobs_failed": 0, "last_claim_at": "x", "uptime_sec": 99, "loop_lag_sec": 240.0}
        },
    )
    f = next(x for x in rep["findings"] if x["id"] == "worker:stocks")
    assert f["severity"] == "warn"
    assert "saturated, not down" in f["detail"]
    assert rep["eod_critical"]["verdict"] == "healthy"


# ── The three-tier universe: what the collector collects, checked how it collects ──


def _ruled(data: dict[str, Any], rows: list[tuple[str, str, int]]) -> dict[str, Any]:
    """Publish a research.option_universe rule into the fake."""
    data["universe"] = rows
    return data


def test_universe_widens_to_the_research_rule() -> None:
    """The doctor checks what `eod-pipeline` enqueues, not the watchlist it predates."""
    data = _ruled(
        _healthy_data(), [("AAPL", "resident", 24), ("PLTR", "core", 24), ("SOFI", "edge", 12)]
    )
    data["live"].update({"PLTR": 4000, "SOFI": 900})
    data["snapshot"].update({"PLTR": 120, "SOFI": 40})
    data["oi"].update({"PLTR": 120, "SOFI": 40})
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    # Four watchlist names plus the two the rule added, split by how they are collected.
    assert rep["universe"]["optionable"] == 6
    assert rep["universe"]["whole_chain"] == 4
    assert rep["universe"]["windowed"] == 2


def test_windowed_names_are_judged_on_presence_not_share() -> None:
    """Core and edge chains hold a strike band by design; 3% of the catalogue is not a gap."""
    data = _ruled(_healthy_data(), [("PLTR", "core", 24)])
    data["live"]["PLTR"] = 4000
    data["snapshot"]["PLTR"] = 120
    data["oi"]["PLTR"] = 120
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    by = {f["id"].split(":", 1)[0]: f for f in rep["findings"]}
    assert by["option_chain_windowed"]["severity"] == "ok"
    assert by["option_oi_windowed"]["severity"] == "ok"
    # PLTR's 4,000 live contracts stay out of the ratio's denominator.
    assert by["option_snapshot"]["expected"] == ">= 90% of 4000"
    assert rep["verdict"] == "healthy"


def test_unreached_windowed_name_is_a_finding() -> None:
    """A name with a live chain and no rows for the session is the failure this exists to see."""
    data = _ruled(_healthy_data(), [("PLTR", "core", 24), ("SOFI", "core", 24)])
    data["live"].update({"PLTR": 4000, "SOFI": 900})
    data["snapshot"]["PLTR"] = 120  # SOFI was never reached
    data["oi"]["PLTR"] = 120
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    f = next(f for f in rep["findings"] if f["id"].startswith("option_chain_windowed"))
    assert f["severity"] == "crit"  # one of two missing, well past 10%
    assert f["missing_sample"] == ["SOFI"]
    assert f["fix"] == {
        "action": "enqueue-slot",
        "slot": "eod-pipeline",
        "force": True,
        "date": SESSION.isoformat(),
    }


def test_one_absent_name_in_a_large_universe_is_a_warning() -> None:
    """A single name the vendor answered nothing for is not a failed session."""
    ruled = [(f"SYM{i:03d}", "core", 24) for i in range(20)]
    data = _ruled(_healthy_data(), ruled)
    for sym, _tier, _months in ruled:
        data["live"][sym] = 900
        data["snapshot"][sym] = 40
        data["oi"][sym] = 40
    del data["snapshot"]["SYM007"]
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    f = next(f for f in rep["findings"] if f["id"].startswith("option_chain_windowed"))
    assert f["severity"] == "warn"
    assert f["missing_sample"] == ["SYM007"]


def test_windowed_name_without_a_live_chain_is_not_a_gap() -> None:
    """No unexpired contracts means nothing to collect — the C-B3 attribution."""
    data = _ruled(_healthy_data(), [("PLTR", "core", 24), ("SENEA", "edge", 12)])
    data["live"]["PLTR"] = 4000  # SENEA lists no live contracts at all
    data["snapshot"]["PLTR"] = 120
    data["oi"]["PLTR"] = 120
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    f = next(f for f in rep["findings"] if f["id"].startswith("option_chain_windowed"))
    assert f["severity"] == "ok"
    assert f["expected"] == "1 with a live chain"


def test_presence_checks_do_not_gate_the_research_batch() -> None:
    """Widening what blocks dbt is a decision about the gate, not a new check's side effect."""
    data = _ruled(_healthy_data(), [("PLTR", "core", 24), ("SOFI", "core", 24)])
    data["live"].update({"PLTR": 4000, "SOFI": 900})
    data["snapshot"]["PLTR"] = 120
    data["oi"]["PLTR"] = 120
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    assert rep["verdict"] == "critical"
    assert rep["eod_critical"]["verdict"] == "healthy"
    assert not [i for i in rep["eod_critical"]["findings"] if "windowed" in i]


# ── C-F2: overdue is the contract's deadline, not a calendar rollover ──


def _no_fundamentals() -> dict[str, Any]:
    data = _healthy_data()
    data["ratios"] = 0
    data["short_volume"] = 0
    return data


def test_fundamentals_are_not_critical_before_their_deadline() -> None:
    """New York midnight is 04:00 UTC in daylight time; the slot publishes at 04:30.

    The old rule escalated on `session_is_today`, so every summer night had a
    half-hour window where the whole session read critical for data not yet due.
    """
    just_after_ny_midnight = datetime(2026, 9, 5, 4, 10, tzinfo=timezone.utc)
    rep = doc.run_doctor(_Conn(_no_fundamentals()), now=just_after_ny_midnight, watchlist=UNIVERSE)
    f = next(f for f in rep["findings"] if f["id"].startswith("fundamentals_market"))
    assert f["severity"] == "ok"
    assert f["auto_fixable"] is False
    assert "due" in f["detail"]


def test_fundamentals_not_yet_due_leave_the_self_heal_healthy() -> None:
    """00:45 UTC is when the nightly self-heal asks; the slot runs at 04:30.

    A warning here was the whole of the "degraded" verdict on 7 of 7 nights
    from 09-16 to 09-26.
    """
    self_heal_hour = datetime(2026, 9, 5, 0, 45, tzinfo=timezone.utc)
    rep = doc.run_doctor(_Conn(_no_fundamentals()), now=self_heal_hour, watchlist=UNIVERSE)
    assert not [f["id"] for f in rep["findings"] if f["severity"] != "ok"
                and f["id"].startswith("fundamentals_market")]
    assert not [p for p in rep["prescriptions"] if p.get("slot") == "fundamentals-market"]


def test_fundamentals_are_critical_once_the_deadline_passes() -> None:
    past_the_deadline = datetime(2026, 9, 6, 3, 0, tzinfo=timezone.utc)
    rep = doc.run_doctor(_Conn(_no_fundamentals()), now=past_the_deadline, watchlist=UNIVERSE)
    f = next(f for f in rep["findings"] if f["id"].startswith("fundamentals_market"))
    assert f["severity"] == "crit"
    assert f["auto_fixable"] is True


# ── Ratios are a session behind short volume ──


def test_ratios_are_read_a_session_behind_the_one_reported() -> None:
    """The Sunday that read critical with nothing missing.

    The slot run the morning after a Friday brought Friday's short volume and
    Thursday's ratios, because Thursday's was the vendor's latest when it
    asked. Friday's ratios come with Monday's short volume. Asking for Friday's
    ratios on Sunday found none, past a deadline that fell at 02:00 UTC.
    """
    thursday = SESSIONS[-2]
    data = _healthy_data()
    data["ratios_by_date"] = {thursday: 4000}
    conn = _Conn(data)
    sunday_afternoon = datetime(2026, 9, 6, 15, 54, tzinfo=timezone.utc)
    rep = doc.run_doctor(conn, now=sunday_afternoon, watchlist=UNIVERSE)
    f = next(f for f in rep["findings"] if f["id"].startswith("fundamentals_market"))
    assert rep["session"] == SESSION.isoformat()
    assert f["severity"] == "ok"
    assert thursday.isoformat() in f["expected"]
    asked = [
        p for q, p in conn.statements
        if "from raw_market.ratios" in q and "session-baseline" not in q
    ]
    assert asked == [(thursday,)]


def test_a_missing_ratios_session_is_still_critical() -> None:
    """Holding the reported session's ratios does not excuse the one owed."""
    data = _healthy_data()
    data["ratios_by_date"] = {SESSION: 4000}
    past_the_deadline = datetime(2026, 9, 6, 3, 0, tzinfo=timezone.utc)
    rep = doc.run_doctor(_Conn(data), now=past_the_deadline, watchlist=UNIVERSE)
    f = next(f for f in rep["findings"] if f["id"].startswith("fundamentals_market"))
    assert f["severity"] == "crit"
    assert f["actual"] == {"ratios": 0, "short_volume": data["short_volume"]}


# ── Landed short: a whole-market count against its own recent sessions ──


def _ratios_baseline(n: int = 4790) -> list[tuple[date, int]]:
    return [(d, n) for d in SESSIONS[:-1]]


def test_ratios_a_third_short_are_refetched_before_the_deadline() -> None:
    """2026-09-21 and 09-22: 3,217 ratios against ~4,790, and the doctor said ok.

    Above the absolute floor of 2,000, and inside the 30h deadline at every hour
    the heal asks — while the vendor serves the publication for a day at most.
    """
    data = _healthy_data()
    data["ratios"] = 3217
    data["session_baseline"] = {"ratios": _ratios_baseline()}
    after_the_slot = datetime(2026, 9, 5, 5, 30, tzinfo=timezone.utc)
    rep = doc.run_doctor(_Conn(data), now=after_the_slot, watchlist=UNIVERSE)
    f = next(f for f in rep["findings"] if f["id"].startswith("fundamentals_market"))
    assert f["severity"] == "warn"
    assert f["auto_fixable"] is True
    assert "ratios >= 4311" in f["expected"]
    assert "Landed short" in f["detail"]
    assert [p for p in rep["prescriptions"] if p.get("slot") == "fundamentals-market"]


def test_short_volume_short_is_refetched_too() -> None:
    data = _healthy_data()
    data["short_volume"] = 9000
    data["session_baseline"] = {"short_volume": [(d, 15300) for d in SESSIONS[:-1]]}
    rep = doc.run_doctor(
        _Conn(data), now=datetime(2026, 9, 5, 5, 30, tzinfo=timezone.utc), watchlist=UNIVERSE
    )
    f = next(f for f in rep["findings"] if f["id"].startswith("fundamentals_market"))
    assert f["severity"] == "warn"
    assert f["auto_fixable"] is True


def test_a_whole_session_against_its_baseline_is_ok() -> None:
    data = _healthy_data()
    data["ratios"] = 4796
    data["session_baseline"] = {"ratios": _ratios_baseline()}
    rep = doc.run_doctor(
        _Conn(data), now=datetime(2026, 9, 5, 5, 30, tzinfo=timezone.utc), watchlist=UNIVERSE
    )
    f = next(f for f in rep["findings"] if f["id"].startswith("fundamentals_market"))
    assert f["severity"] == "ok"
    assert f["auto_fixable"] is False


def test_too_little_history_falls_back_to_the_absolute_floor() -> None:
    """A new feed has no sessions to be judged against; two are not a median."""
    data = _healthy_data()
    data["ratios"] = 2500
    data["session_baseline"] = {"ratios": _ratios_baseline()[:2]}
    rep = doc.run_doctor(
        _Conn(data), now=datetime(2026, 9, 5, 5, 30, tzinfo=timezone.utc), watchlist=UNIVERSE
    )
    f = next(f for f in rep["findings"] if f["id"].startswith("fundamentals_market"))
    assert f["severity"] == "ok"
    assert f"ratios >= {doc.RATIOS_MIN_ROWS}" in f["expected"]


# ── Failure counts come from the record; retries come from what is still there ──


def _failing(**kw: Any) -> dict[str, Any]:
    data = _healthy_data()
    data.update(kw)
    return data


def test_failure_counts_come_from_the_samples_not_the_surviving_rows() -> None:
    """40,000 finished rows was fifteen minutes at 2,700 jobs a minute.

    Counting the rows still on the queue answered "how many failed today" with
    however many happened to survive the trim.
    """
    rep = doc.run_doctor(
        _Conn(
            _failing(
                failed_samples=[("option_daily", 1956)],
                failed=[{"kind": "option_daily", "n": 12, "sample_error": "invalid ticker", "ids": [7, 8]}],
            )
        ),
        now=NOW,
        watchlist=UNIVERSE,
    )
    f = next(x for x in rep["findings"] if x["id"] == "failed:option_daily")
    assert f["actual"] == 1956  # what the record says
    assert "12 still on the queue and not yet retried" in f["detail"]
    assert f["fix"] == {"action": "retry-jobs", "kind": "option_daily", "job_ids": [7, 8]}


def test_failures_already_retried_are_not_offered_again() -> None:
    """TD-281: a retry adds a job with the same payload_hash and leaves the failed row.

    The prescription took the newest 50 failed rows whether or not they had been
    retried, so after one heal every later heal deduped the same 50 and an outage
    of 131 failures never got past them (2026-10-09, Massive key rotation).
    """
    conn = _Conn(
        _failing(
            failed_samples=[("option_daily", 4)],
            failed=[{"kind": "option_daily", "n": 81, "sample_error": "Unknown API Key (HTTP 401)", "ids": [9550721, 9550719]}],
        )
    )
    rep = doc.run_doctor(conn, now=NOW, watchlist=UNIVERSE)
    sql = next(q for q, _ in conn.statements if "status = 'failed'" in q and "group by kind" in q)
    assert "not exists" in sql
    assert "r.kind = f.kind and r.payload_hash = f.payload_hash and r.id > f.id" in sql
    f = next(x for x in rep["findings"] if x["id"] == "failed:option_daily")
    # The samples undercount here (4); the finding says how many are still to retry.
    assert "81 still on the queue and not yet retried" in f["detail"]
    assert f["fix"]["job_ids"] == [9550721, 9550719]


def test_a_kind_whose_rows_were_all_trimmed_still_reports_but_offers_no_retry() -> None:
    rep = doc.run_doctor(
        _Conn(_failing(failed_samples=[("stock_daily", 41)], failed=[])),
        now=NOW,
        watchlist=UNIVERSE,
    )
    f = next(x for x in rep["findings"] if x["id"] == "failed:stock_daily")
    assert f["actual"] == 41
    assert "no error text or retry survives" in f["detail"]
    assert f["fix"] is None
    assert f["auto_fixable"] is False


def test_without_the_sample_table_the_queue_rows_still_answer() -> None:
    """An older database has no samples; the check degrades, it does not vanish."""
    rep = doc.run_doctor(
        _Conn(
            _failing(
                failed_samples=[],
                failed=[{"kind": "option_daily", "n": 6, "sample_error": "boom", "ids": [1]}],
            )
        ),
        now=NOW,
        watchlist=UNIVERSE,
    )
    f = next(x for x in rep["findings"] if x["id"] == "failed:option_daily")
    assert f["actual"] == 6
    assert "still on the queue" not in f["detail"]


# ── Partition runway: running out is an outage, not a degradation ──


def _bound(to_date: str) -> str:
    return f"FOR VALUES FROM ('2026-01-01 00:00:00+00') TO ('{to_date} 00:00:00+00')"


def test_a_table_running_out_of_partitions_is_reported() -> None:
    """A row with no partition to land in is rejected outright."""
    data = _healthy_data()
    data["partitions"] = [("option_snapshot", True, _bound("2026-09-20"))]
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    f = next(x for x in rep["findings"] if x["id"] == "partition_runway:option_snapshot")
    # Sixteen days from the 2026-09-04 session: short of the runway, but there
    # is still time for the nightly build-ahead to do it.
    assert f["severity"] == "warn"
    assert f["actual"] == "16 days"
    assert "through 2026-09-20" in f["detail"]
    assert "builds them ahead automatically" in f["detail"]


def test_two_weeks_of_runway_is_critical() -> None:
    """Close enough that the next build-ahead is the last chance to matter."""
    data = _healthy_data()
    data["partitions"] = [("option_snapshot", True, _bound("2026-09-12"))]
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    f = next(x for x in rep["findings"] if x["id"] == "partition_runway:option_snapshot")
    assert f["severity"] == "crit"


def test_not_owning_the_table_is_critical_however_far_out_it_reaches() -> None:
    """The plugin cannot extend a table it does not own, so time does not help."""
    data = _healthy_data()
    data["partitions"] = [("option_snapshot", False, _bound("2026-10-10"))]
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    f = next(x for x in rep["findings"] if x["id"] == "partition_runway:option_snapshot")
    assert f["severity"] == "crit"
    assert "make ownership-sql" in f["detail"]


def test_a_long_runway_is_not_a_finding() -> None:
    data = _healthy_data()
    data["partitions"] = [("option_snapshot", True, _bound("2027-06-01"))]
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    assert not [x for x in rep["findings"] if x["id"].startswith("partition_runway:")]


def test_the_furthest_partition_is_the_one_that_counts() -> None:
    """Several partitions per table; the runway is the last one, not the first."""
    data = _healthy_data()
    data["partitions"] = [
        ("option_snapshot", True, _bound("2026-09-10")),
        ("option_snapshot", True, _bound("2027-06-01")),
    ]
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    assert not [x for x in rep["findings"] if x["id"].startswith("partition_runway:")]


def test_a_retired_table_running_out_is_not_an_alarm() -> None:
    """option_trades is not collected; its runway ran out and nothing writes there."""
    data = _healthy_data()
    data["partitions"] = [("option_trades", False, _bound("2026-08-27"))]
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    assert not [x for x in rep["findings"] if x["id"].startswith("partition_runway:")]
    assert not [x for x in rep["findings"] if x["id"] == "partition_ownership"]


def test_ownership_is_reported_before_the_runway_matters() -> None:
    """It guarantees the runway will one day run out unfixably; do not wait for that."""
    data = _healthy_data()
    data["partitions"] = [("option_snapshot", False, _bound("2027-06-01"))]
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    assert not [x for x in rep["findings"] if x["id"].startswith("partition_runway:")]
    f = next(x for x in rep["findings"] if x["id"] == "partition_ownership")
    assert f["actual"] == 1
    assert "option_snapshot" in f["detail"]
    assert "make ownership-sql" in f["detail"]


def test_owning_every_table_raises_nothing() -> None:
    data = _healthy_data()
    data["partitions"] = [("option_snapshot", True, _bound("2027-06-01"))]
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    assert not [x for x in rep["findings"] if x["id"] == "partition_ownership"]


# ── The chain arrived, and it is wrong ────────────────────────────────────────


def _degraded_report(today: dict[str, tuple[int, float]], **over: Any) -> dict[str, Any]:
    data = _healthy_data()
    data["iv_by_session"] = _steady_iv(today=today)
    data.update(over)
    return doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)


def _by_id(rep: dict[str, Any]) -> dict[str, Any]:
    return {f["id"].split(":", 1)[0]: f for f in rep["findings"]}


def test_a_chain_that_is_thin_and_hot_is_flagged_the_same_evening() -> None:
    """Both halves of the signal, on one name, on one session.

    Measured by Research on 2026-09-22: twelve underlyings held about half
    their usual IV-bearing contracts at two to three times the usual IV, with
    the sessions either side normal. AJG's own IV that day solved to 0.337 out
    of option_daily, matching its neighbours, so the quotes were right and the
    snapshot of them was not.
    """
    rep = _degraded_report({"MSFT": (180, 1.28)})  # 45% of 400 rows, 2.8x the IV
    f = _by_id(rep)["option_snapshot_degraded"]
    assert f["severity"] == "warn"
    assert f["actual"] == 1
    assert f["missing_sample"] == ["MSFT"]
    assert "180 rows vs 400" in f["detail"]


def test_neither_half_of_the_signal_fires_alone() -> None:
    """A thin session is ordinary, and IV moves on its own. Only both is a fault."""
    thin = _by_id(_degraded_report({"MSFT": (180, 0.46)}))["option_snapshot_degraded"]
    hot = _by_id(_degraded_report({"MSFT": (395, 1.28)}))["option_snapshot_degraded"]
    assert thin["severity"] == "ok" and hot["severity"] == "ok"


def test_a_name_with_no_baseline_is_not_accused() -> None:
    """Not arrived is not a finding.

    A name added to research.option_universe yesterday has one prior session,
    and judging it against that would make every addition look broken on its
    second day.
    """
    data = _healthy_data()
    iv = _steady_iv()
    for day in BASELINE_SESSIONS[:-1]:
        iv[day] = [row for row in iv[day] if row[0] != "NVDA"]
    iv[SESSION.isoformat()] = [
        (u, 40, 1.40) if u == "NVDA" else (u, 400, 0.45) for u in UNIVERSE
    ]
    data["iv_by_session"] = iv
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    assert _by_id(rep)["option_snapshot_degraded"]["severity"] == "ok"


def test_a_tiny_baseline_is_noise_not_a_signal() -> None:
    """Half of six is three. Under the floor the two ratios mean nothing."""
    data = _healthy_data()
    data["iv_by_session"] = _steady_iv(rows=6, today={"MSFT": (2, 1.40)})
    rep = doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)
    assert _by_id(rep)["option_snapshot_degraded"]["severity"] == "ok"


def test_an_unanswerable_comparison_is_unprobed_not_clean() -> None:
    """A cancelled query is not a reading of zero.

    The widest read in the report runs on its own budget, and when it does not
    come back no name is cleared and none is accused.
    """
    class _Blind(_Conn):
        def cursor(self) -> Any:
            cur = super().cursor()
            real = cur.execute

            def execute(query: str, params: Any = None) -> None:
                if "/* doctor: degraded-snapshot */" in " ".join(query.lower().split()):
                    raise RuntimeError("canceling statement due to statement timeout")
                real(query, params)

            cur.execute = execute  # type: ignore[method-assign]
            return cur

    rep = doc.run_doctor(_Blind(_healthy_data()), now=NOW, watchlist=UNIVERSE)
    f = _by_id(rep)["option_snapshot_degraded"]
    assert f["severity"] == "warn"
    assert "unprobed" in f["detail"]
    assert f["actual"] is None
    assert f["fix"] is None, "an unanswered question prescribes nothing"


def test_the_repair_refetches_only_the_names_that_came_back_wrong() -> None:
    """Re-running the slot to reach twelve names would enqueue all 662.

    The whole point of a same-evening repair is that it has to fit in the
    evening. Dedup is a partial index over pending and running rows, so an
    identical payload whose original job is done enqueues again, and the
    handler upserts onto the same session anchor.
    """
    rep = _degraded_report({"MSFT": (180, 1.28), "SPY": (100, 1.50)})
    fix = _by_id(rep)["option_snapshot_degraded"]["fix"]
    assert fix["action"] == "enqueue" and fix["kind"] == "option_snapshot"
    assert [p["underlying"] for p in fix["payloads"]] == ["MSFT", "SPY"]
    assert {p["trade_date"] for p in fix["payloads"]} == {SESSION.isoformat()}
    assert fix in [
        {k: v for k, v in p.items() if k != "finding_ids"} for p in rep["prescriptions"]
    ]


def test_the_repair_buys_the_same_strike_floor_the_slot_does(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refetch that dropped the floor would put a thin name back to ±15%.

    The window comes from the one function the slot uses, so every knob the
    slot reads has to reach it from here too.
    """
    seen: dict[str, Any] = {}

    def _spy(conn: Any, names: Any, **kw: Any) -> dict[str, tuple[float, float, str]]:
        seen.update(kw)
        return {"XEL": (40.0, 95.0, "2026-12-18")}

    monkeypatch.setattr(doc, "load_snapshot_windows", _spy)
    cfg = {
        "slots": {
            "eod-pipeline": {"expiries": 3, "strike_pct": 0.15, "min_days": 60,
                             "min_strikes_each_side": 6}
        }
    }
    fix = doc._snapshot_refetch_fix(
        _Conn(_healthy_data()), ["XEL"], session=SESSION, tier_of={"XEL": "core"}, cfg=cfg
    )
    assert seen["min_strikes_each_side"] == 6
    assert fix is not None and fix["payloads"][0]["strike_gte"] == 40.0


def test_a_session_the_chain_no_longer_reflects_prescribes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The vendor only ever returns the current chain, so this one is lost.

    Saying so is the finding; handing over a call that would write today's
    greeks under a past session's key would be worse than silence.
    """
    monkeypatch.setattr(doc, "chain_session", lambda conn, now=None: SESSION + timedelta(days=3))
    rep = _degraded_report({"MSFT": (180, 1.28)})
    f = _by_id(rep)["option_snapshot_degraded"]
    assert f["severity"] == "warn" and f["fix"] is None
    assert "no longer be re-observed" in f["detail"]


def test_the_degraded_check_does_not_gate_the_research_batch() -> None:
    """Widening what blocks dbt is a decision about the gate, not a side effect."""
    rep = _degraded_report({"MSFT": (180, 1.28)})
    assert rep["verdict"] == "degraded"
    assert rep["eod_critical"]["verdict"] == "healthy"
    assert "option_snapshot_degraded" not in doc.EOD_CRITICAL_CHECKS


def test_heal_enqueues_one_job_per_named_underlying(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[Any] = []
    monkeypatch.setattr(
        doc, "insert_jobs_bulk", lambda conn, specs: sent.append(specs) or [1, 2]
    )
    rep = _degraded_report({"MSFT": (180, 1.28), "SPY": (100, 1.50)})
    out = doc.heal(_Conn(_healthy_data()), report=rep, finding_ids=[
        f"option_snapshot_degraded:{SESSION.isoformat()}"
    ])
    assert len(sent) == 1 and len(sent[0]) == 2
    assert [spec[1]["underlying"] for spec in sent[0]] == ["MSFT", "SPY"]
    assert all(spec[0] == "option_snapshot" for spec in sent[0])
    assert out["enqueued"] == 2


# ── Spot behind the chain ────────────────────────────────────────────────────


def _spot_report(spots: list[tuple[str, Any, Any, bool]], **over: Any) -> dict[str, Any]:
    data = _healthy_data()
    data["chain_spot"] = spots
    data.update(over)
    return doc.run_doctor(_Conn(data), now=NOW, watchlist=UNIVERSE)


def test_an_active_ticker_with_no_close_is_a_fault() -> None:
    """The whole-market pull returns every active ticker, so a gap there is ours.

    Research's primary ATM IV read requires ``underlying_price IS NOT NULL``, so
    an underlying with no spot contributes nothing however complete its chain is
    — and nothing said so until this check. SPX sat in exactly that state with
    29,786 vendor IVs a session until 0.43.0.
    """
    spots = [(u, 100.0, "vendor", True) for u in UNIVERSE[:-1]] + [
        (UNIVERSE[-1], None, None, True)
    ]
    f = _by_id(_spot_report(spots))["chain_spot"]
    assert f["severity"] == "warn"
    assert f["actual"] == 1 and UNIVERSE[-1] in f["detail"]
    assert "dropped a name it should have had" in f["detail"]


def test_a_limit_the_vendor_will_not_move_is_a_boundary_not_a_fault() -> None:
    """``boundary`` is the Console's own definition, from the coverage matrix:
    "a boundary is not a gap: the vendor cannot backfill it".

    Both unpriced causes this side cannot fix land there. With three severities
    the check had to spend either ``warn`` or ``ok`` on them and got it wrong
    either way: ``warn`` leaves the report permanently amber for something no
    refetch touches, and ``ok`` paints a derived spot green, which claims a
    vendor close nobody holds.
    """
    derived = [(u, 100.0, "vendor", True) for u in UNIVERSE[:-1]] + [
        (UNIVERSE[-1], 7713.5, "SPYx10", True)
    ]
    inactive = [(u, 100.0, "vendor", True) for u in UNIVERSE[:-1]] + [
        (UNIVERSE[-1], None, None, False)
    ]
    for spots in (derived, inactive):
        rep = _spot_report(spots)
        f = _by_id(rep)["chain_spot"]
        assert f["severity"] == "boundary"
        assert rep["verdict"] != "degraded", "a boundary moves no verdict"

    # And a live ticker the pull dropped is still ours, even beside a boundary.
    both = [(u, 100.0, "vendor", True) for u in UNIVERSE[:-2]] + [
        (UNIVERSE[-2], 7713.5, "SPYx10", True),
        (UNIVERSE[-1], None, None, True),
    ]
    assert _by_id(_spot_report(both))["chain_spot"]["severity"] == "warn"


def test_an_active_ticker_that_printed_no_trade_is_a_boundary() -> None:
    """2026-12-02, AES and TECH: both still active in raw_market.ticker, the
    whole-market snapshot listed them at close 0 / volume 0 and minute bars
    ended 12-01 (deal pins near 15.03 and 72.9). The check called the pull at
    fault and held the report amber for 13 hours; no refetch reaches a close
    that was never printed. The control: the same name with no snapshot row
    (volume unknown) is still the pull's fault.
    """
    untraded = [(u, 100.0, "vendor", True) for u in UNIVERSE[:-1]] + [
        (UNIVERSE[-1], None, None, True, 0)
    ]
    rep = _spot_report(untraded)
    f = _by_id(rep)["chain_spot"]
    assert f["severity"] == "boundary"
    assert "printed no trade" in f["detail"] and UNIVERSE[-1] in f["detail"]
    assert rep["verdict"] != "degraded"

    unknown = [(u, 100.0, "vendor", True) for u in UNIVERSE[:-1]] + [
        (UNIVERSE[-1], None, None, True, None)
    ]
    assert _by_id(_spot_report(unknown))["chain_spot"]["severity"] == "warn"


def test_the_summary_accounts_for_every_severity() -> None:
    """A hard-coded "crit · warn · ok" dropped findings out of the count the
    moment a fourth severity existed, and the line still read as complete."""
    spots = [(u, 100.0, "vendor", True) for u in UNIVERSE[:-1]] + [
        (UNIVERSE[-1], 7713.5, "SPYx10", True)
    ]
    rep = _spot_report(spots)
    counted = sum(int(part.split()[0]) for part in rep["summary"].split(" · "))
    assert counted == len(rep["findings"]), rep["summary"]
    assert "boundary" in rep["summary"]
    for sev in doc.SEVERITIES:
        assert any(sev in part for part in rep["summary"].split(" · ")) or sev == "crit"


def test_every_finding_uses_a_severity_from_the_vocabulary() -> None:
    """Nothing invents a fifth value the Console cannot colour."""
    rep = doc.run_doctor(_Conn(_healthy_data()), now=NOW, watchlist=UNIVERSE)
    unknown = sorted({f["severity"] for f in rep["findings"]} - set(doc.SEVERITIES))
    assert not unknown, unknown


def test_an_inactive_ticker_with_no_close_is_named_but_is_not_our_fault() -> None:
    """Measured 2026-09-25: AVB, ISSC, SATS and WBS had chains and no close.

    Their stock_daily stops in June and August 2026, and raw_market.ticker has
    AVB / ISSC / WBS at active=false with no row at all for SATS. Measured
    2026-09-26, all four are delisted: the vendor's reference listing gives each
    a delisted_utc and its own per-ticker aggregates end on the same session
    ours do, so there is no close to fetch. The inactive flag is not why the
    closes stopped — stock_daily_grouped never reads it — so the detail must not
    say it is. Reporting this at ``warn`` would leave the doctor permanently
    amber for something no refetch can fix, which is how a surface teaches
    people to ignore it. It is counted and named, and the detail points at the
    one lever that works.
    """
    spots = [(u, 100.0, "vendor", True) for u in UNIVERSE[:-2]] + [
        (UNIVERSE[-2], None, None, False),
        (UNIVERSE[-1], None, None, False),
    ]
    f = _by_id(_spot_report(spots))["chain_spot"]
    assert f["severity"] == "boundary", "no refetch would fix it, so it must not shout"
    assert f["actual"] == 2, "still counted — silence would be worse"
    assert UNIVERSE[-1] in f["detail"] and UNIVERSE[-2] in f["detail"]
    assert "option universe" in f["detail"], "the detail names the one lever that works"
    assert "symbol_source_void" not in f["detail"], (
        "a skip list only the fundamentals and SEC rotates read — prescribing it "
        "would send a reader to a table that cannot change what the chain slot collects"
    )
    assert set(f["missing_sample"]) == {UNIVERSE[-1], UNIVERSE[-2]}


def test_a_derived_spot_is_named_but_is_not_a_fault() -> None:
    """An index level needs a plan we do not hold; the ETF is the answer we chose.

    So it reports at ``ok`` — but it reports, because SPY x 10 measured 0.41%
    below SPX and a reader who cannot tell it from a vendor close will eventually
    solve an IV with it, which costs about 1.8 vol points.
    """
    spots = [(u, 100.0, "vendor", True) for u in UNIVERSE[:-1]] + [
        (UNIVERSE[-1], 7713.5, "SPYx10", True)
    ]
    f = _by_id(_spot_report(spots))["chain_spot"]
    assert f["severity"] == "boundary", "the plan's edge is not a defect"
    assert f["actual"] == 0
    assert "SPYx10" in f["detail"] and UNIVERSE[-1] in f["detail"]
    assert "not to solve an IV" in f["detail"]


def test_the_spot_check_does_not_gate_the_research_batch() -> None:
    """Widening what blocks the batch is a decision about the gate."""
    assert "chain_spot" not in doc.EOD_CRITICAL_CHECKS
    rep = _spot_report([(u, None, None, True) for u in UNIVERSE])
    assert _by_id(rep)["chain_spot"]["severity"] == "warn"
    assert rep["eod_critical"]["verdict"] == "healthy", "it reports, it does not gate"


def test_an_unanswerable_spot_probe_is_not_a_clean_bill() -> None:
    """A cancelled query reads neither as "no spot anywhere" nor as "all fine"."""

    class _Boom(_Conn):
        def cursor(self) -> Any:
            cur = super().cursor()
            inner = cur.execute

            def execute(query: str, params: Any = None) -> None:
                if "/* doctor: chain-spot */" in " ".join(query.lower().split()):
                    raise RuntimeError("canceling statement due to statement timeout")
                inner(query, params)

            cur.execute = execute  # type: ignore[method-assign]
            return cur

    rep = doc.run_doctor(_Boom(_healthy_data()), now=NOW, watchlist=UNIVERSE)
    f = _by_id(rep)["chain_spot"]
    assert f["severity"] == "warn" and "unprobed" in f["detail"]
    assert f["actual"] is None, "no count was measured, so none is claimed"


def test_the_spot_probe_reads_one_contract_per_underlying() -> None:
    """The whole-chain read took 69s on 2026-09-28 once ANALYZE had seen the anchor.

    Its plan followed the anchor's row estimate: an unseen anchor was costed at
    one row and read by index, a seen one at ~250,000 rows and hashed against
    all of stock_daily twice. Naming one contract per underlying down to the
    view's primary key leaves the planner nothing to estimate.
    """
    conn = _Conn(_healthy_data())
    doc.run_doctor(conn, now=NOW, watchlist=UNIVERSE)
    (q, params), = [(q, p) for q, p in conn.statements if "/* doctor: chain-spot */" in q]
    assert "distinct on" not in q, "a sort over every chain row at the anchor"
    assert q.count("cross join lateral") == 2 and q.count("limit 1") == 2
    assert "v.option_ticker = one.option_ticker and v.snapshot_ts = %s" in q
    syms, *anchors, session = params
    assert sorted(syms) == sorted(UNIVERSE)
    assert anchors == [doc.session_anchor(SESSION)] * 2
    assert session == SESSION and "ss.session_date = %s" in q


def test_the_vendor_label_has_one_definition() -> None:
    """The view writes it, the doctor compares against it, nobody spells it twice."""
    from bifrost_market_data.ingest.index_options import VENDOR_SPOT_SOURCE
    from bifrost_market_data.schema.ddl import OPTION_SNAPSHOT_WITH_STOCK_VIEW_SQL as sql

    assert f"THEN '{VENDOR_SPOT_SOURCE}'" in sql
    assert doc.VENDOR_SPOT_SOURCE is VENDOR_SPOT_SOURCE
