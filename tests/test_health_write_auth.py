"""2026-12-02, sweep 6: write routes let any caller through when
MARKET_DATA_WRITE_TOKEN is empty, and whether PROD's is empty could not be
seen without reading the Secret. /health says armed, open (explicit
opt-out) or closed, never the token; the empty cases are the control."""

from bifrost_market_data.api import health as health_mod


def test_health_says_whether_writes_check_a_token(monkeypatch):
    monkeypatch.setattr(health_mod, "_probe_db", lambda: "unreachable")
    monkeypatch.setenv("MARKET_DATA_WRITE_TOKEN", "s3cret-value")
    body = health_mod.health()
    assert body["write_auth"] == "armed"
    assert "s3cret-value" not in str(body)
    monkeypatch.delenv("MARKET_DATA_WRITE_TOKEN", raising=False)
    monkeypatch.delenv("PLUGIN_OPERATOR_TOKEN", raising=False)
    monkeypatch.delenv("PLATFORM_OPERATOR_TOKEN", raising=False)
    assert health_mod.health()["write_auth"] == "open"
    monkeypatch.delenv("MARKET_DATA_WRITE_OPEN", raising=False)
    assert health_mod.health()["write_auth"] == "closed"
