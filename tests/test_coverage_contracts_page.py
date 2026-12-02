"""2026-12-02, console survey: the console wrote the contracts page's cap (500)
into its own code. The answer now carries limit, max_limit and truncated; one
extra row is fetched to tell whether more remain, and a page that fits exactly
(the control) is not truncated."""

from bifrost_market_data.api import coverage


class _Cur:
    def __init__(self, rows):
        self.rows, self.sql_args = rows, None

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, args):
        self.sql_args = args

    def fetchall(self):
        return self.rows


class _Conn:
    def __init__(self, rows):
        self.cur = _Cur(rows)

    def cursor(self):
        return self.cur


def _row(i):
    return (f"S{i}", 10 - i, 1, 1, None, None, None)


def test_the_page_says_its_cap_and_whether_more_remain(monkeypatch):
    monkeypatch.setattr(coverage, "table_exists", lambda *a: True)
    conn = _Conn([_row(i) for i in range(3)])
    out = coverage.query_contracts_coverage(conn, limit=2)
    assert conn.cur.sql_args == (3,)
    assert out["count"] == 2 and out["truncated"] is True
    assert out["limit"] == 2 and out["max_limit"] == coverage.CONTRACTS_MAX_LIMIT

    exact = coverage.query_contracts_coverage(_Conn([_row(i) for i in range(2)]), limit=2)
    assert exact["count"] == 2 and exact["truncated"] is False
