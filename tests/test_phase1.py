import json
import zlib

import pandas as pd
import pytest

from polybot import config
from polybot.http import _UsSigner
from polybot.live import live_trading as lt
from polybot.recorder.book_recorder import parse_book


def test_parse_book_sorts_and_keeps_raw():
    body = {"marketData": {"bids": [{"px": {"value": "0.40"}, "qty": "10"}, {"px": {"value": "0.45"}, "qty": "5"}],
                           "offers": [{"px": {"value": "0.55"}, "qty": "7"}, {"px": {"value": "0.50"}, "qty": "3"}],
                           "state": "MARKET_STATE_OPEN", "stats": {"lastTradePx": {"value": "0.47"}}}}
    row = parse_book("x", body, 1000, 1100)
    assert row[0] == config.VENUE_US
    assert row[6:10] == (0.45, 5.0, 0.50, 3.0)
    assert json.loads(row[12])[0] == [0.45, 5.0]
    assert json.loads(zlib.decompress(row[-1])) == body
    assert row[2] < row[3]  # request time strictly before response time


def test_parse_empty_book():
    row = parse_book("x", {"marketData": {"bids": [], "offers": [], "state": "MARKET_STATE_EXPIRED"}}, 1, 2)
    assert row[6] is None and row[8] is None


def test_trade_timestamps_normalise_to_utc():
    s = pd.Series(["2026-12-01T17:00:00.074403055-05:00"])
    ts = pd.to_datetime(s, utc=True, format="ISO8601")
    assert str(ts.iloc[0]) == "2026-12-01 22:00:00.074403055+00:00"


def test_live_disabled_by_default(monkeypatch, tmp_path):
    monkeypatch.delenv(lt.LIVE_ENV_FLAG, raising=False)
    with pytest.raises(lt.LiveTradingDisabled):
        lt.LiveTrader()


def test_live_requires_all_limits(monkeypatch, tmp_path):
    monkeypatch.setenv(lt.LIVE_ENV_FLAG, lt.LIVE_ENV_VALUE)
    p = tmp_path / "live.json"
    p.write_text(json.dumps({"enabled": True, "max_position_per_market_usd": 10, "max_daily_loss_usd": 5}))
    with pytest.raises(lt.LiveTradingDisabled, match="max_total_exposure_usd"):
        lt.load_limits(p)
    p.write_text(json.dumps({"enabled": False}))
    with pytest.raises(lt.LiveTradingDisabled, match="enabled"):
        lt.load_limits(p)


def test_live_submit_never_places_orders(monkeypatch):
    t = object.__new__(lt.LiveTrader)
    with pytest.raises(NotImplementedError):
        t.submit("mkt", 1)


def test_risk_gate():
    g = lt.RiskGate(lt.HardLimits(10, 5, 15))
    g.check("a", 9)
    with pytest.raises(lt.LiveTradingDisabled):
        g.check("a", 11)
    g.position_usd = {"a": 9, "b": 5}
    with pytest.raises(lt.LiveTradingDisabled):
        g.check("c", 2)
    g.position_usd = {}
    g.realized_pnl_today = -5
    with pytest.raises(lt.LiveTradingDisabled):
        g.check("a", 1)


def test_signer_does_not_leak_secret(monkeypatch):
    import base64
    secret = base64.b64encode(b"\x01" * 32).decode()
    monkeypatch.setenv("POLYMARKET_KEY_ID", "kid-123")
    monkeypatch.setenv("POLYMARKET_SECRET_KEY", secret)
    s = _UsSigner()
    assert secret not in repr(s) and "kid-123" not in repr(s)
    h = s.headers("GET", "/v1/ws/markets")
    assert secret not in json.dumps(h)


def test_no_hardcoded_keys_in_repo():
    import re
    pat = re.compile(r"(POLYMARKET_SECRET_KEY|secret_key)\s*=\s*['\"][A-Za-z0-9+/=]{20,}")
    for f in config.REPO_ROOT.rglob("*.py"):
        if "data" in f.parts:
            continue
        assert not pat.search(f.read_text()), f
