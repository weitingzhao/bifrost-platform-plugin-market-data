"""2026-12-02, sweep 6: write routes let any caller through when
MARKET_DATA_WRITE_TOKEN is empty, and whether PROD's is empty could not be
seen without reading the Secret. /health now says armed or open, never the
token; the empty case is the control."""

from bifrost_market_data.api import health as health_mod


def test_health_says_whether_writes_check_a_token(monkeypatch):
    monkeypatch.setattr(health_mod, "_probe_db", lambda: "unreachable")
    monkeypatch.setattr(health_mod, "write_token_expected", lambda: "s3cret-value")
    body = health_mod.health()
    assert body["write_auth"] == "armed"
    assert "s3cret-value" not in str(body)
    monkeypatch.setattr(health_mod, "write_token_expected", lambda: "")
    assert health_mod.health()["write_auth"] == "open"
