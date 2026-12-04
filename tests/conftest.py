"""Most API tests post to write routes without a token; they run with the
local-run opt-out. Tests of write auth itself clear or set it explicitly."""

import pytest


@pytest.fixture(autouse=True)
def _write_open_for_local_tests(monkeypatch):
    monkeypatch.setenv("MARKET_DATA_WRITE_OPEN", "1")
