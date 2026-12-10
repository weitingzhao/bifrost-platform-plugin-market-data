"""DB-read coverage routes under ``/market/coverage/*`` (Wave 5-B)."""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta, timezone
from typing import Any

from fastapi import APIRouter, HTTPException, Query

from bifrost_market_data.api.deps import (
    as_date,
    connect_db,
    iso_value,
    normalize_symbol,
    estimated_rows,
    require_db,
    resolve_market_schema,
    row_dict,
    safe_count,
    table_exists,
)
from bifrost_market_data.api.slow_cache import BackgroundCache
from bifrost_market_data.quality import run_all_checks
from bifrost_market_data.scheduler.daily import resolve_watchlist_with_source

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/coverage", tags=["coverage"])

# Every ``raw_market`` symbol column here is compared and grouped bare. Each
# table carries an index leading with that column, and ``UPPER(TRIM(col))`` hid
# it from the planner: a point question became a scan of the whole table or of
# every partition in range, and a whole-table count gave up an index-only scan
# for a sort that spilled to disk. The wrapper bought nothing: enumerating the
# distinct values through those indexes on 2026-09-26 found none that differ
# from their UPPER(TRIM()) form — 665 option_contract, 658 option_snapshot, 660
# option_daily underlyings, 20,836 stock_daily symbols — because ingest writes
# them normalised. Inputs go through ``normalize_symbol`` instead. The same
# holds for Research's four features.option_metric_* tables read below: 656-658
# symbols each, none unnormalised, and the bare count 0.26s against 0.72-0.84s
# on atm_iv (2026-09-26).

_RECENT_SNAPSHOT_DAYS = 7
_RECENT_BAR_DAYS = 7

# Legacy coverage keys → canonical features.* table names (Wave 7).
_ANALYTICS_TABLE_MAP: dict[str, str] = {
    "max_pain_daily": "option_metric_max_pain_daily",
    "atm_iv_daily": "option_metric_atm_iv_daily",
    "pcr_daily": "option_metric_pcr_daily",
    "iv_percentile_daily": "option_metric_iv_percentile_daily",
}


def _analytics_metric_summary(conn: Any, legacy_table: str) -> dict[str, Any] | None:
    """Aggregate symbol/day coverage for one features.option_metric_* table."""
    canonical = _ANALYTICS_TABLE_MAP.get(legacy_table, legacy_table)
    if not table_exists(conn, "features", canonical):
        return None
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT
                    COUNT(DISTINCT symbol)::bigint AS symbols,
                    COUNT(DISTINCT trade_date)::bigint AS days,
                    MAX(trade_date) AS latest
                FROM features.{canonical}
                """
            )
            row = cur.fetchone()
        if not row:
            return {"symbols": 0, "days": 0, "latest": None}
        return {
            "symbols": int(row[0] or 0),
            "days": int(row[1] or 0),
            "latest": iso_value(row[2]),
        }
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        return None


def query_inventory(conn: Any) -> dict[str, Any]:
    """One-glance inventory: breadth × depth × analytics scope (watchlist-bound)."""
    watchlist_symbols, scope = resolve_watchlist_with_source(conn, limit=200)

    stock_daily: dict[str, Any] | None = None
    if table_exists(conn, "market", "stock_daily"):
        # Split aggregates: a single COUNT(DISTINCT)+COUNT+MIN/MAX scan exceeds the
        # bifrost role's 2s statement_timeout and aborts the whole inventory txn.
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT MIN(bar_date), MAX(bar_date) FROM raw_market.stock_daily"
                )
                bounds = cur.fetchone()
                cur.execute("SELECT COUNT(*)::bigint FROM raw_market.stock_daily")
                total_row = cur.fetchone()
                cur.execute(
                    "SELECT COUNT(DISTINCT symbol)::bigint FROM raw_market.stock_daily"
                )
                sym_row = cur.fetchone()
            if bounds or total_row or sym_row:
                stock_daily = {
                    "symbols": int((sym_row[0] if sym_row else 0) or 0),
                    "total_rows": int((total_row[0] if total_row else 0) or 0),
                    "min_date": iso_value(bounds[0] if bounds else None),
                    "max_date": iso_value(bounds[1] if bounds else None),
                }
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            stock_daily = None

    # Stock minute schema exists but is not in the active ingest policy.
    stock_min = None

    option: dict[str, Any] | None = None
    option_payload: dict[str, Any] = {
        "underlyings": 0,
        "total_contracts": 0,
        "total_expiries": 0,
        "snapshot_symbols": 0,
        "snapshot_latest": None,
        "oi_symbols": 0,
        "oi_latest": None,
    }
    if table_exists(conn, "market", "option_contract"):
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        COUNT(DISTINCT underlying)::bigint AS underlyings,
                        COUNT(*)::bigint AS total_contracts,
                        COUNT(DISTINCT expiry)::bigint AS total_expiries
                    FROM raw_market.option_contract
                    """
                )
                row = cur.fetchone()
            if row:
                option_payload["underlyings"] = int(row[0] or 0)
                option_payload["total_contracts"] = int(row[1] or 0)
                option_payload["total_expiries"] = int(row[2] or 0)
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
    if table_exists(conn, "market", "option_snapshot"):
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        COUNT(DISTINCT underlying)::bigint AS symbols,
                        MAX(snapshot_ts)::date AS latest
                    FROM raw_market.option_snapshot
                    """
                )
                row = cur.fetchone()
            if row:
                option_payload["snapshot_symbols"] = int(row[0] or 0)
                option_payload["snapshot_latest"] = iso_value(row[1])
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
    if table_exists(conn, "market", "option_open_interest"):
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        COUNT(DISTINCT underlying)::bigint AS symbols,
                        MAX(trade_date) AS latest
                    FROM raw_market.option_open_interest
                    """
                )
                row = cur.fetchone()
            if row:
                option_payload["oi_symbols"] = int(row[0] or 0)
                option_payload["oi_latest"] = iso_value(row[1])
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
    if any(
        option_payload[k]
        for k in (
            "underlyings",
            "total_contracts",
            "total_expiries",
            "snapshot_symbols",
            "oi_symbols",
        )
    ) or option_payload["snapshot_latest"] or option_payload["oi_latest"]:
        option = option_payload

    analytics = {
        "max_pain": _analytics_metric_summary(conn, "max_pain_daily"),
        "atm_iv": _analytics_metric_summary(conn, "atm_iv_daily"),
        "pcr": _analytics_metric_summary(conn, "pcr_daily"),
        "iv_percentile": _analytics_metric_summary(conn, "iv_percentile_daily"),
    }

    return {
        "ok": True,
        "scope": scope,
        "watchlist_symbols": watchlist_symbols,
        "stock_daily": stock_daily,
        "stock_min": stock_min,
        "option": option,
        "analytics": analytics,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


#: Tables too large to count. ``option_daily`` measured 37.3M rows on
#: 2026-09-10 and its ``COUNT(*)`` did not finish inside 180s; the retired
#: sepa-stats panel had been timing out on exactly that and reporting the
#: timeout as a null the console painted red.
_ESTIMATED_COUNTS: tuple[str, ...] = ("option_daily",)


def query_freshness(conn: Any) -> list[dict[str, Any]]:
    """Every ``ops_jobs.ingest_freshness`` row, ordered by dimension.

    The one query behind both ``db-summary``'s ``freshness`` and
    ``coverage/freshness``. The platform's liveness probe reads the latter
    every 30 s; measured 2026-10-07 in the API pod, db-summary's counts cost
    4.6 s and this read 0.013 s. ``/market/status``'s ``freshness_summary`` is
    no substitute: it keeps the 20 most recent rows and drops the rest.
    """
    if not table_exists(conn, "ops_jobs", "ingest_freshness"):
        return []
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT dimension, last_run_at, rows_written, status, updated_at
                FROM ops_jobs.ingest_freshness
                ORDER BY dimension ASC
                """
            )
            rows = cur.fetchall() or []
        cols = ("dimension", "last_run_at", "rows_written", "status", "updated_at")
        return [row_dict(r, cols) for r in rows]
    except Exception:
        return []


def query_db_summary(conn: Any) -> dict[str, Any]:
    """Aggregate row counts and ingest freshness dimensions.

    The four tables at the end arrived when ``coverage/sepa-stats`` was retired
    in 0.31.0. That endpoint had asked the same question against the ``market``
    schema, which has been an alias for ``raw_market`` since the wave relocate:
    its guard resolved the alias and its query did not, so every one of its ten
    tables raised ``UndefinedTable`` into a bare ``except`` and came back null.
    Ten tables with data read as ten empty ones, and the panel rendered
    "0/10 today" in red. There is one table list here now, not two.
    """
    counts: dict[str, int | None] = {
        "tickers": safe_count(conn, "market.ticker"),
        "ticker_related": safe_count(conn, "market.ticker_related"),
        "ticker_type": safe_count(conn, "market.ticker_type"),
        "stock_daily": safe_count(conn, "market.stock_daily"),
        "option_contract": safe_count(conn, "market.option_contract"),
        "option_snapshot": safe_count(conn, "market.option_snapshot"),
        "option_open_interest": safe_count(conn, "market.option_open_interest"),
        "corporate_action": safe_count(conn, "market.corporate_action"),
        "stock_minute": safe_count(conn, "market.stock_minute"),
        "stock_snapshot": safe_count(conn, "market.stock_snapshot"),
        # Estimated, and named as such below — never silently mixed in with
        # the exact ones.
        "option_daily": estimated_rows(conn, "market.option_daily"),
    }
    freshness = query_freshness(conn)
    return {
        "ok": True,
        "source": "db",
        "counts": counts,
        # Which of the counts are planner estimates rather than COUNT(*). A
        # reader who cannot tell the two apart has been handed a number with no
        # error bar and no way to ask for one.
        "estimated": list(_ESTIMATED_COUNTS),
        "freshness": freshness,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def _fetch_watchlist_symbols(conn: Any, *, limit: int = 80) -> list[str]:
    """Prefer platform-api union (schedule.yaml); fall back to option underlyings."""
    symbols, _source = resolve_watchlist_with_source(conn, limit=limit)
    return symbols


def query_watchlist_coverage(conn: Any, *, limit: int = 80) -> dict[str, Any]:
    syms, source = resolve_watchlist_with_source(conn, limit=limit)
    symbols_out: list[dict[str, Any]] = []
    if syms and table_exists(conn, "market", "option_contract"):
        # Normalised here rather than trusted: the list can come from the
        # platform union, its cache, a DB query or option_contract itself.
        # Order is kept — the option_contract fallback ranks by contract count.
        keys = list(dict.fromkeys(k for k in map(normalize_symbol, syms) if k))
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        underlying AS sym,
                        COUNT(*)::bigint AS contract_count,
                        COUNT(DISTINCT expiry)::bigint AS expiries,
                        MAX(updated_at) AS newest_contract_ts
                    FROM raw_market.option_contract
                    WHERE underlying = ANY(%s)
                    GROUP BY underlying
                    """,
                    (keys,),
                )
                by_sym = {}
                cols = ("symbol", "contract_count", "expiries", "newest_contract_ts")
                for row in cur.fetchall() or []:
                    d = row_dict(row, cols)
                    d["symbol"] = d.pop("sym", None) or (row[0] if row else None)
                    by_sym[str(d["symbol"]).upper()] = d
            for sym in keys:
                symbols_out.append(
                    by_sym.get(
                        sym,
                        {"symbol": sym, "contract_count": 0, "expiries": 0, "newest_contract_ts": None},
                    )
                )
        except Exception:
            symbols_out = [{"symbol": s} for s in syms]
    else:
        symbols_out = [{"symbol": s} for s in syms]

    return {
        "ok": True,
        "source": source,
        "symbols_count": len(symbols_out),
        "symbols": symbols_out,
    }


def query_greeks_coverage(
    conn: Any,
    *,
    symbol: str | None = None,
    limit: int = 100,
) -> dict[str, Any]:
    if not table_exists(conn, "market", "option_snapshot"):
        return {"ok": True, "rows": [], "count": 0, "symbol": symbol}
    clauses: list[str] = []
    params: list[Any] = []
    sym = normalize_symbol(symbol) if symbol else None
    if sym:
        clauses.append("underlying = %s")
        params.append(sym)
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    sql = f"""
        WITH latest AS (
            SELECT DISTINCT ON (option_ticker)
                underlying AS symbol,
                iv, delta, gamma, theta, vega, snapshot_ts
            FROM raw_market.option_snapshot
            {where}
            ORDER BY option_ticker, snapshot_ts DESC
        )
        SELECT
            symbol,
            COUNT(*)::bigint AS total_contracts,
            COUNT(iv)::bigint AS with_iv,
            COUNT(delta)::bigint AS with_delta,
            COUNT(CASE WHEN delta IS NOT NULL AND gamma IS NOT NULL
                        AND theta IS NOT NULL AND vega IS NOT NULL THEN 1 END)::bigint AS with_full_greeks,
            MAX(snapshot_ts) AS newest_ts
        FROM latest
        GROUP BY symbol
        ORDER BY total_contracts DESC, symbol ASC
        LIMIT %s
    """
    params.append(limit)
    with conn.cursor() as cur:
        cur.execute(sql, tuple(params))
        raw = cur.fetchall() or []
    cols = ("symbol", "total_contracts", "with_iv", "with_delta", "with_full_greeks", "newest_ts")
    rows = [row_dict(r, cols) for r in raw]
    return {"ok": True, "rows": rows, "count": len(rows), "symbol": sym}


# The most rows GET /coverage/contracts returns in one answer; the answer
# carries it so pages read the cap instead of writing it down.
CONTRACTS_MAX_LIMIT = 500


def query_contracts_coverage(conn: Any, *, limit: int = 100) -> dict[str, Any]:
    """Option contract coverage per underlying, largest first. The answer says
    the limit used, the most allowed, and whether more underlyings remain."""
    page = {"limit": limit, "max_limit": CONTRACTS_MAX_LIMIT, "truncated": False}
    if not table_exists(conn, "market", "option_contract"):
        return {"ok": True, "rows": [], "count": 0, **page}
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                underlying AS symbol,
                COUNT(*)::bigint AS contract_count,
                COUNT(DISTINCT expiry)::bigint AS expiries,
                COUNT(DISTINCT strike)::bigint AS strikes,
                MIN(expiry) AS min_expiry,
                MAX(expiry) AS max_expiry,
                MAX(updated_at) AS newest_updated_at
            FROM raw_market.option_contract
            GROUP BY underlying
            ORDER BY contract_count DESC, symbol ASC
            LIMIT %s
            """,
            (limit + 1,),
        )
        raw = cur.fetchall() or []
    page["truncated"] = len(raw) > limit
    raw = raw[:limit]
    cols = (
        "symbol",
        "contract_count",
        "expiries",
        "strikes",
        "min_expiry",
        "max_expiry",
        "newest_updated_at",
    )
    rows = [row_dict(r, cols) for r in raw]
    return {"ok": True, "rows": rows, "count": len(rows), **page}


def query_option_contracts_reference_gap(
    conn: Any,
    *,
    symbol: str,
    limit: int = 500,
) -> dict[str, Any]:
    sym = normalize_symbol(symbol)
    if not sym:
        return {"ok": False, "error": "symbol is required"}
    if not table_exists(conn, "market", "option_contract"):
        return {"ok": True, "symbol": sym, "gap_count": 0, "gaps": []}
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                option_ticker,
                underlying,
                expiry,
                strike,
                option_right,
                exercise_style,
                shares_per_contract
            FROM raw_market.option_contract
            WHERE underlying = %s
              AND (
                    TRIM(COALESCE(option_ticker, '')) = ''
                 OR expiry IS NULL
                 OR strike IS NULL
                 OR TRIM(COALESCE(option_right::text, '')) = ''
                 OR exercise_style IS NULL
                 OR TRIM(exercise_style) = ''
                 OR shares_per_contract IS NULL
              )
            ORDER BY expiry NULLS LAST, strike NULLS LAST, option_ticker
            LIMIT %s
            """,
            (sym, limit),
        )
        raw = cur.fetchall() or []
    cols = (
        "option_ticker",
        "underlying",
        "expiry",
        "strike",
        "option_right",
        "exercise_style",
        "shares_per_contract",
    )
    gaps = [row_dict(r, cols) for r in raw]
    return {
        "ok": True,
        "symbol": sym,
        "gap_count": len(gaps),
        "gaps": gaps,
        "note": "Simplified local gap: incomplete contract identity or nullable reference fields.",
    }


def query_option_snapshots_contracts_gap(
    conn: Any,
    *,
    symbol: str,
    recent_days: int = _RECENT_SNAPSHOT_DAYS,
) -> dict[str, Any]:
    sym = normalize_symbol(symbol)
    if not sym:
        return {"ok": False, "error": "symbol is required"}
    if not table_exists(conn, "market", "option_contract"):
        return {"ok": True, "symbol": sym, "missing_snapshot_count": 0, "contracts": []}
    with conn.cursor() as cur:
        cur.execute(
            """
            WITH recent_snaps AS (
                SELECT DISTINCT option_ticker
                FROM raw_market.option_snapshot
                WHERE underlying = %s
                  AND snapshot_ts >= NOW() - (%s || ' days')::interval
            )
            SELECT
                c.option_ticker,
                c.expiry,
                c.strike,
                c.option_right,
                c.updated_at
            FROM raw_market.option_contract c
            LEFT JOIN recent_snaps s ON s.option_ticker = c.option_ticker
            WHERE c.underlying = %s
              AND s.option_ticker IS NULL
            ORDER BY c.expiry, c.strike, c.option_ticker
            LIMIT 500
            """,
            (sym, recent_days, sym),
        )
        raw = cur.fetchall() or []
        cur.execute(
            """
            SELECT COUNT(*)::bigint FROM raw_market.option_contract
            WHERE underlying = %s
            """,
            (sym,),
        )
        total_row = cur.fetchone()
        total = int(total_row[0] or 0) if total_row else 0
    cols = ("option_ticker", "expiry", "strike", "option_right", "updated_at")
    contracts = [row_dict(r, cols) for r in raw]
    return {
        "ok": True,
        "symbol": sym,
        "recent_days": recent_days,
        "contract_total": total,
        "missing_snapshot_count": len(contracts),
        "contracts": contracts,
        "note": "Simplified local gap: contracts with no snapshot in recent window.",
    }


def query_option_bars_contracts_gap(
    conn: Any,
    *,
    symbol: str,
    recent_days: int = _RECENT_BAR_DAYS,
) -> dict[str, Any]:
    sym = normalize_symbol(symbol)
    if not sym:
        return {"ok": False, "error": "symbol is required"}
    if not table_exists(conn, "market", "option_contract"):
        return {"ok": True, "symbol": sym, "missing_bar_count": 0, "contracts": []}
    with conn.cursor() as cur:
        cur.execute(
            """
            WITH recent_bars AS (
                SELECT DISTINCT option_ticker
                FROM raw_market.option_daily
                WHERE underlying = %s
                  AND bar_date >= CURRENT_DATE - (%s || ' days')::interval
            )
            SELECT
                c.option_ticker,
                c.expiry,
                c.strike,
                c.option_right
            FROM raw_market.option_contract c
            LEFT JOIN recent_bars b ON b.option_ticker = c.option_ticker
            WHERE c.underlying = %s
              AND b.option_ticker IS NULL
            ORDER BY c.expiry, c.strike, c.option_ticker
            LIMIT 500
            """,
            (sym, recent_days, sym),
        )
        raw = cur.fetchall() or []
    cols = ("option_ticker", "expiry", "strike", "option_right")
    contracts = [row_dict(r, cols) for r in raw]
    return {
        "ok": True,
        "symbol": sym,
        "recent_days": recent_days,
        "missing_bar_count": len(contracts),
        "contracts": contracts,
        "note": "Simplified local gap: contracts with no option_daily bar in recent window.",
    }


def query_bar_quality_detail(
    conn: Any,
    *,
    symbol: str,
    days: int = 90,
) -> dict[str, Any]:
    sym = normalize_symbol(symbol)
    if not sym:
        return {"ok": False, "error": "symbol is required"}
    if not table_exists(conn, "market", "stock_daily"):
        return {"ok": True, "symbol": sym, "latest_date": None, "daily": [], "summary": {}}
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                bar_date,
                open, high, low, close, volume, vwap
            FROM raw_market.stock_daily
            WHERE symbol = %s
              AND bar_date >= CURRENT_DATE - (%s || ' days')::interval
            ORDER BY bar_date DESC
            """,
            (sym, days),
        )
        raw = cur.fetchall() or []
        cur.execute(
            """
            SELECT
                COUNT(*)::bigint,
                MIN(bar_date),
                MAX(bar_date)
            FROM raw_market.stock_daily
            WHERE symbol = %s
            """,
            (sym,),
        )
        summary_row = cur.fetchone()
    cols = ("bar_date", "open", "high", "low", "close", "volume", "vwap")
    daily: list[dict[str, Any]] = []
    for row in raw:
        d = row_dict(row, cols)
        ohlc_ok = all(d.get(k) is not None for k in ("open", "high", "low", "close"))
        d["ohlc_complete"] = ohlc_ok
        daily.append(d)
    summary = {}
    if summary_row:
        summary = {
            "row_count": int(summary_row[0] or 0),
            "min_date": iso_value(summary_row[1]),
            "max_date": iso_value(summary_row[2]),
        }
    latest = daily[0]["bar_date"] if daily else None
    return {"ok": True, "symbol": sym, "table": "stock_daily", "latest_date": latest, "summary": summary, "daily": daily}


def query_snapshot_quality_detail(
    conn: Any,
    *,
    symbol: str,
    days: int = 30,
) -> dict[str, Any]:
    sym = normalize_symbol(symbol)
    if not sym:
        return {"ok": False, "error": "symbol is required"}
    if not table_exists(conn, "market", "option_snapshot"):
        return {"ok": True, "symbol": sym, "latest_date": None, "daily": [], "expiries": []}
    with conn.cursor() as cur:
        cur.execute(
            """
            WITH daily_latest AS (
                SELECT DISTINCT ON (
                    DATE(timezone('America/New_York', snapshot_ts)),
                    option_ticker
                )
                    DATE(timezone('America/New_York', snapshot_ts)) AS snap_day,
                    iv, delta, gamma, theta, vega, open_interest, day_close
                FROM raw_market.option_snapshot
                WHERE underlying = %s
                  AND snapshot_ts >= NOW() - (%s || ' days')::interval
                ORDER BY DATE(timezone('America/New_York', snapshot_ts)),
                         option_ticker,
                         snapshot_ts DESC
            )
            SELECT
                snap_day,
                COUNT(*)::int AS contract_count,
                ROUND(COUNT(iv)::numeric / NULLIF(COUNT(*), 0) * 100, 1) AS iv_pct,
                ROUND(COUNT(CASE WHEN delta IS NOT NULL AND gamma IS NOT NULL
                                 AND theta IS NOT NULL AND vega IS NOT NULL
                            THEN 1 END)::numeric / NULLIF(COUNT(*), 0) * 100, 1) AS full_greeks_pct,
                ROUND(COUNT(open_interest)::numeric / NULLIF(COUNT(*), 0) * 100, 1) AS oi_pct
            FROM daily_latest
            GROUP BY snap_day
            ORDER BY snap_day DESC
            """,
            (sym, days),
        )
        raw = cur.fetchall() or []
    daily = [
        {
            "snap_day": iso_value(r[0]),
            "contract_count": int(r[1] or 0),
            "iv_pct": float(r[2]) if r[2] is not None else None,
            "full_greeks_pct": float(r[3]) if r[3] is not None else None,
            "oi_pct": float(r[4]) if r[4] is not None else None,
        }
        for r in raw
    ]
    return {
        "ok": True,
        "symbol": sym,
        "source": "db",
        "latest_date": daily[0]["snap_day"] if daily else None,
        "daily": daily,
        "expiries": [],
    }


def query_stock_day_gap(
    conn: Any,
    *,
    symbol: str,
    years: int = 5,
) -> dict[str, Any]:
    sym = normalize_symbol(symbol)
    if not sym:
        return {"ok": False, "error": "symbol is required"}
    start = date.today() - timedelta(days=years * 365)
    from bifrost_market_data.trading_calendar import expected_trading_days

    expected_days = expected_trading_days(conn, start=start, end=date.today())

    covered: set[date] = set()
    if table_exists(conn, "market", "stock_daily"):
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT bar_date
                FROM raw_market.stock_daily
                WHERE symbol = %s
                  AND bar_date >= %s
                """,
                (sym, start),
            )
            covered = {d for d in (as_date(r[0]) for r in (cur.fetchall() or [])) if d}

    missing = [d.isoformat() for d in expected_days if d not in covered]
    return {
        "ok": True,
        "symbol": sym,
        "lookback_years": years,
        "expected_trading_days": len(expected_days),
        "covered_days": len(covered),
        "missing_days": len(missing),
        "missing_dates": missing[:120],
        "note": "Calendar gap using market.us_market_holiday (weekday − NYSE closed).",
    }


def query_stock_day_quality_detail(
    conn: Any,
    *,
    symbol: str,
    days: int = 90,
) -> dict[str, Any]:
    return query_bar_quality_detail(conn, symbol=symbol, days=days)


#: The verdict every reader wants first — 4/4 PASS or not — cost 12 seconds
#: measured 2026-09-10, because its checks read the session across stock_daily,
#: the chains and open interest. That put the page's *macro* answer behind the
#: same wait as its detail, so the reader paid for depth before asking for it.
#: Served from the last pass while the next runs, like inventory and dimensions.
QUALITY_CACHE = BackgroundCache("quality-score")
QUALITY_STATEMENT_TIMEOUT = "600s"

#: Same shape, no verdict: a panel can tell "still checking" from "checked, and
#: it failed". Never PASS — an empty answer must not read as a healthy one.
_QUALITY_EMPTY: dict[str, Any] = {
    "ok": True,
    "summary": None,
    "checks": [],
    "watchlist_source_count": None,
}


def _quality_payload() -> dict[str, Any]:
    conn = connect_db(statement_timeout=QUALITY_STATEMENT_TIMEOUT)
    try:
        return run_all_checks(conn)
    finally:
        try:
            conn.close()
        except Exception:  # noqa: BLE001 — a close that fails must not lose the answer
            pass


@router.get("/quality-score")
def coverage_quality_score(
    refresh: bool = Query(False, description="recompute instead of reading the cached answer"),
) -> dict[str, Any]:
    """Run P7 data-quality checks (stock daily / option snapshot / OI / freshness)."""
    if not refresh:
        return QUALITY_CACHE.read("quality-score", _quality_payload, empty=_QUALITY_EMPTY)
    try:
        return QUALITY_CACHE.compute_now("quality-score", _quality_payload)
    except Exception as exc:
        logger.exception("coverage quality score failed")
        raise HTTPException(status_code=503, detail=str(exc)) from exc


#: The inventory's widest read is one full pass over ~14M ``stock_daily`` rows
#: to count distinct symbols: 151 seconds on 2026-09-09 under backfill load,
#: against a 60-second API gateway, so the reader is served the last answer
#: while the next is computed.
#:
#: That entry once also said the bare column measured *slower* (401s). It does
#: not: on 2026-09-26, alternated, the wrapped count was a sequential scan with a
#: 270 MB on-disk sort (13.8s, 9.0s) and the bare one an index-only scan with no
#: sort at all (10.9s cold, 3.7s warm). The same held on option_contract (534 ms
#: against 86 ms) and option_open_interest (2.6s against 0.5s). The 401s was a
#: cold cache read second, not the wrapper.
INVENTORY_CACHE = BackgroundCache("inventory")
#: No gateway sits in front of the background pass, so it gets a real budget.
INVENTORY_STATEMENT_TIMEOUT = "600s"

#: What a caller sees before the first pass has finished. Same shape, no
#: figures: a panel can tell "still counting" from "counted, and it is zero".
_INVENTORY_EMPTY: dict[str, Any] = {
    "ok": True,
    "scope": None,
    "watchlist_symbols": [],
    "stock_daily": None,
    "stock_min": None,
    "option": None,
    "analytics": {},
    "generated_at": None,
}


def _inventory_payload() -> dict[str, Any]:
    conn = connect_db(statement_timeout=INVENTORY_STATEMENT_TIMEOUT)
    try:
        return query_inventory(conn)
    finally:
        try:
            conn.close()
        except Exception:  # noqa: BLE001 — a close that fails must not lose the answer
            pass


@router.get("/inventory")
def coverage_inventory(
    refresh: bool = Query(False, description="recompute instead of reading the cached answer"),
) -> dict[str, Any]:
    """Aggregate data scope — one-glance inventory of all tracked data."""
    if not refresh:
        return INVENTORY_CACHE.read("inventory", _inventory_payload, empty=_INVENTORY_EMPTY)
    try:
        return INVENTORY_CACHE.compute_now("inventory", _inventory_payload)
    except Exception as exc:
        logger.exception("coverage inventory failed")
        raise HTTPException(status_code=503, detail=str(exc)) from exc


#: The counts took 63 s a request over the week to 2026-12-09 while one open panel asked every 60 s, which held
#: BifrostAPIHighLatency up; the reader gets the last answer instead.
DB_SUMMARY_CACHE = BackgroundCache("db-summary")

#: What a caller sees before the first count has finished: no figures, not zeros.
_DB_SUMMARY_EMPTY: dict[str, Any] = {
    "ok": True,
    "source": "db",
    "counts": {},
    "estimated": list(_ESTIMATED_COUNTS),
    "freshness": [],
    "generated_at": None,
}


def _db_summary_payload() -> dict[str, Any]:
    conn = connect_db(statement_timeout=INVENTORY_STATEMENT_TIMEOUT)
    try:
        return query_db_summary(conn)
    finally:
        try:
            conn.close()
        except Exception:  # noqa: BLE001 — a close that fails must not lose the answer
            pass


@router.get("/db-summary")
def coverage_db_summary(
    refresh: bool = Query(False, description="recompute instead of reading the cached answer"),
) -> dict[str, Any]:
    """Row counts per table; the freshness in it is as old as the counts (``/freshness`` reads it live)."""
    if not refresh:
        return DB_SUMMARY_CACHE.read("db-summary", _db_summary_payload, empty=_DB_SUMMARY_EMPTY)
    try:
        return DB_SUMMARY_CACHE.compute_now("db-summary", _db_summary_payload)
    except Exception as exc:
        logger.exception("coverage db summary failed")
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.get("/freshness")
def coverage_freshness() -> dict[str, Any]:
    """db-summary's ``freshness`` and nothing else — no whole-database counts."""
    conn = require_db()
    try:
        return {
            "ok": True,
            "source": "db",
            "freshness": query_freshness(conn),
            "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
    finally:
        conn.close()


@router.get("/watchlist")
def coverage_watchlist(limit: int = Query(80, ge=1, le=200)) -> dict[str, Any]:
    conn = require_db()
    try:
        return query_watchlist_coverage(conn, limit=limit)
    finally:
        conn.close()


#: The option chain panel's own headline, over the *whole* population rather
#: than the page the detail table shows. Measured 2026-09-10: the console asked
#: for 500 underlyings and drew a ring reading "301/500" while the estate held
#: 570 and 379 of them were at target — the numerator was truncated by the same
#: limit as the denominator, so both halves of the ratio were wrong. A headline
#: has no page.
#:
#: Cached because aggregating does not make it cheap: rolled up to a single row
#: the greeks pass still measured 40.5s and the contract pass 9.9s. The cost is
#: the DISTINCT ON over 2M snapshot rows, not the rows returned.
CHAIN_CACHE = BackgroundCache("chain-headline")
CHAIN_STATEMENT_TIMEOUT = "600s"

#: Same shape, no figures — "still counting" must be distinguishable from
#: "counted, and it is zero".
_CHAIN_EMPTY: dict[str, Any] = {"ok": True, "contracts": None, "greeks": None}


def query_chain_headline(conn: Any) -> dict[str, Any]:
    """One row per question: how big the catalogue is, and how much of the live
    chain carries a full set of greeks.

    Greeks fill is not one of the four axes and cannot be derived from them: a
    row can be present, fresh and continuous while its delta is null, which is
    what the vendor returns for a contract nothing has quoted. It belongs to
    this panel, so this panel gets to state it — for every underlying, not the
    first five hundred.

    Bounded to one session, which is the correction that matters. The first cut
    of this took ``DISTINCT ON (option_ticker)`` over all of option_snapshot, so
    a contract last seen in August contributed its August row: measured
    2026-09-10, 244,548 contracts had ever been snapshotted while only 187,456
    were in that evening's chain, and the 57,092 that had dropped out carried
    most of the missing greeks. The all-history ratio read 86.1% and the
    session's own read 93.8%.

    This is C-B1 again — a ratio's numerator must come from its own
    denominator's population — and it was copied in from
    ``query_greeks_coverage``, which still has it and has no console consumer.
    Both halves come from the same session now, so a half-written session (the
    intraday chain's benchmarks at 14:30, before the evening sweep) gives a
    smaller sample rather than a false reading; ``session`` says which one it is.
    """
    out: dict[str, Any] = {"ok": True, "contracts": None, "greeks": None}
    if table_exists(conn, "market", "option_contract"):
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(DISTINCT underlying)::int,
                       COUNT(*)::bigint,
                       MIN(expiry), MAX(expiry)
                FROM raw_market.option_contract
                """
            )
            row = cur.fetchone()
        if row:
            out["contracts"] = {
                "underlyings": int(row[0] or 0),
                "contracts": int(row[1] or 0),
                "min_expiry": iso_value(row[2]),
                "max_expiry": iso_value(row[3]),
            }
    if table_exists(conn, "market", "option_snapshot"):
        with conn.cursor() as cur:
            cur.execute(
                """
                WITH bound AS (
                    SELECT max((snapshot_ts AT TIME ZONE 'America/New_York')::date) AS d
                    FROM raw_market.option_snapshot
                    WHERE snapshot_ts >= now() - interval '10 days'
                ),
                latest AS (
                    SELECT DISTINCT ON (option_ticker)
                        underlying AS symbol, delta, gamma, theta, vega
                    FROM raw_market.option_snapshot s, bound b
                    WHERE (s.snapshot_ts AT TIME ZONE 'America/New_York')::date = b.d
                    ORDER BY option_ticker, snapshot_ts DESC
                ),
                per AS (
                    SELECT symbol, COUNT(*) AS n,
                           COUNT(CASE WHEN delta IS NOT NULL AND gamma IS NOT NULL
                                       AND theta IS NOT NULL AND vega IS NOT NULL
                                 THEN 1 END) AS complete
                    FROM latest GROUP BY symbol
                )
                SELECT COUNT(*)::int,
                       SUM(n)::bigint,
                       SUM(complete)::bigint,
                       COUNT(*) FILTER (WHERE complete::numeric / NULLIF(n, 0) >= 0.9)::int,
                       COUNT(*) FILTER (WHERE complete::numeric / NULLIF(n, 0) >= 0.7
                                          AND complete::numeric / NULLIF(n, 0) < 0.9)::int,
                       (SELECT d FROM bound)
                FROM per
                """
            )
            row = cur.fetchone()
        if row:
            n = int(row[1] or 0)
            complete = int(row[2] or 0)
            out["greeks"] = {
                # Which session these contracts were observed in. A reader has
                # to be able to see when it is the intraday chain's handful of
                # benchmarks rather than the evening's full sweep.
                "session": iso_value(row[5]),
                "underlyings": int(row[0] or 0),
                "contracts": n,
                "with_full_greeks": complete,
                "pct_full": round(100.0 * complete / n, 1) if n else None,
                "at_90": int(row[3] or 0),
                "at_70": int(row[4] or 0),
            }
    return out


def _chain_payload() -> dict[str, Any]:
    conn = connect_db(statement_timeout=CHAIN_STATEMENT_TIMEOUT)
    try:
        return query_chain_headline(conn)
    finally:
        try:
            conn.close()
        except Exception:  # noqa: BLE001 — a close that fails must not lose the answer
            pass


@router.get("/chain-headline")
def coverage_chain_headline(
    refresh: bool = Query(False, description="recompute instead of reading the cached answer"),
) -> dict[str, Any]:
    """Catalogue size and greeks fill for the whole chain — the panel's header."""
    if not refresh:
        return CHAIN_CACHE.read("chain-headline", _chain_payload, empty=_CHAIN_EMPTY)
    try:
        return CHAIN_CACHE.compute_now("chain-headline", _chain_payload)
    except Exception as exc:
        logger.exception("coverage chain headline failed")
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.get("/greeks")
def coverage_greeks(
    symbol: str | None = Query(None, description="Optional underlying filter"),
    limit: int = Query(100, ge=1, le=500),
) -> dict[str, Any]:
    conn = require_db()
    try:
        return query_greeks_coverage(conn, symbol=symbol, limit=limit)
    finally:
        conn.close()


@router.get("/contracts")
def coverage_contracts(limit: int = Query(100, ge=1, le=CONTRACTS_MAX_LIMIT)) -> dict[str, Any]:
    conn = require_db()
    try:
        return query_contracts_coverage(conn, limit=limit)
    finally:
        conn.close()


@router.get("/option-contracts-reference-gap")
def coverage_option_contracts_reference_gap(
    symbol: str = Query(..., description="Underlying symbol"),
    limit: int = Query(500, ge=1, le=2000),
) -> dict[str, Any]:
    conn = require_db()
    try:
        result = query_option_contracts_reference_gap(conn, symbol=symbol, limit=limit)
        if not result.get("ok"):
            raise HTTPException(status_code=400, detail=result.get("error", "bad request"))
        return result
    finally:
        conn.close()


@router.get("/option-snapshots-contracts-gap")
def coverage_option_snapshots_contracts_gap(
    symbol: str = Query(..., description="Underlying symbol"),
    recent_days: int = Query(_RECENT_SNAPSHOT_DAYS, ge=1, le=90),
) -> dict[str, Any]:
    conn = require_db()
    try:
        result = query_option_snapshots_contracts_gap(conn, symbol=symbol, recent_days=recent_days)
        if not result.get("ok"):
            raise HTTPException(status_code=400, detail=result.get("error", "bad request"))
        return result
    finally:
        conn.close()


@router.get("/option-bars-contracts-gap")
def coverage_option_bars_contracts_gap(
    symbol: str = Query(..., description="Underlying symbol"),
    recent_days: int = Query(_RECENT_BAR_DAYS, ge=1, le=90),
) -> dict[str, Any]:
    conn = require_db()
    try:
        result = query_option_bars_contracts_gap(conn, symbol=symbol, recent_days=recent_days)
        if not result.get("ok"):
            raise HTTPException(status_code=400, detail=result.get("error", "bad request"))
        return result
    finally:
        conn.close()


@router.get("/bar-quality-detail")
def coverage_bar_quality_detail(
    symbol: str = Query(..., description="Stock symbol"),
    days: int = Query(90, ge=1, le=365),
) -> dict[str, Any]:
    conn = require_db()
    try:
        result = query_bar_quality_detail(conn, symbol=symbol, days=days)
        if not result.get("ok"):
            raise HTTPException(status_code=400, detail=result.get("error", "bad request"))
        return result
    finally:
        conn.close()


@router.get("/snapshot-quality-detail")
def coverage_snapshot_quality_detail(
    symbol: str = Query(..., description="Underlying symbol"),
    days: int = Query(30, ge=1, le=365),
) -> dict[str, Any]:
    conn = require_db()
    try:
        result = query_snapshot_quality_detail(conn, symbol=symbol, days=days)
        if not result.get("ok"):
            raise HTTPException(status_code=400, detail=result.get("error", "bad request"))
        return result
    finally:
        conn.close()


@router.get("/stock-day-gap")
def coverage_stock_day_gap(
    symbol: str = Query(..., description="Stock symbol"),
    years: int = Query(5, ge=1, le=20),
) -> dict[str, Any]:
    conn = require_db()
    try:
        result = query_stock_day_gap(conn, symbol=symbol, years=years)
        if not result.get("ok"):
            raise HTTPException(status_code=400, detail=result.get("error", "bad request"))
        return result
    finally:
        conn.close()


@router.get("/stock-day-quality-detail")
def coverage_stock_day_quality_detail(
    symbol: str = Query(..., description="Stock symbol"),
    days: int = Query(90, ge=1, le=365),
) -> dict[str, Any]:
    conn = require_db()
    try:
        result = query_stock_day_quality_detail(conn, symbol=symbol, days=days)
        if not result.get("ok"):
            raise HTTPException(status_code=400, detail=result.get("error", "bad request"))
        return result
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Per-symbol distributions
# ---------------------------------------------------------------------------


def query_distributions(
    conn: Any,
    *,
    table: str,
    limit: int = 200,
) -> dict[str, Any]:
    """Per-symbol row count distribution for a given table."""
    valid_tables: dict[str, tuple[str, str]] = {
        "stock_daily": ("market", "symbol"),
        "stock_minute": ("market", "symbol"),
        "option_contract": ("market", "underlying"),
        "option_snapshot": ("market", "underlying"),
        "option_open_interest": ("market", "underlying"),
        "option_daily": ("market", "underlying"),
        "stock_financials": ("market", "symbol"),
    }
    if table not in valid_tables:
        return {"ok": False, "error": f"Invalid table; choose from: {list(valid_tables.keys())}"}

    schema, sym_col = valid_tables[table]
    # Resolve the ``market`` → ``raw_market`` alias for the *query*, not only for
    # the guard. Checking with the resolver and then reading the literal schema
    # is how the retired sepa-stats endpoint answered nulls for ten tables that
    # all had data; here it would have been a 500, because this one does not
    # catch. The name in the response stays the resolved one, so a reader is
    # never told a schema that does not exist.
    resolved = resolve_market_schema(conn, schema, table)
    if not resolved:
        return {"ok": True, "table": f"{schema}.{table}", "distributions": [], "count": 0}
    qualified = f"{resolved}.{table}"

    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT {sym_col} AS symbol, COUNT(*)::bigint AS row_count
            FROM {qualified}
            WHERE {sym_col} <> ''
            GROUP BY {sym_col}
            ORDER BY row_count DESC, symbol ASC
            LIMIT %s
            """,
            (limit,),
        )
        rows = cur.fetchall() or []

    distributions = [
        {"symbol": str(r[0]).strip(), "row_count": int(r[1])} for r in rows if r[0]
    ]
    return {"ok": True, "table": qualified, "distributions": distributions, "count": len(distributions)}




@router.get("/distributions")
def coverage_distributions(
    table: str = Query(..., description="Table name (e.g. stock_daily, option_contract)"),
    limit: int = Query(200, ge=1, le=2000),
) -> dict[str, Any]:
    """Per-symbol row count distribution for a given market table."""
    conn = require_db()
    try:
        return query_distributions(conn, table=table, limit=limit)
    finally:
        conn.close()


# Re-export for tests that monkeypatch connect
_connect = connect_db
