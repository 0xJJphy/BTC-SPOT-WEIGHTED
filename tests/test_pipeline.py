import os
import subprocess
import sys
from datetime import datetime, timezone

import pandas as pd
import psycopg2
import pytest

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path.insert(0, ROOT)
import btc_spot_pipeline as p  # noqa: E402

DAY_MS = 86_400_000
SECRET = "s3cr3t-pass"


class FakeResponse:
    status_code = 200

    def __init__(self, data):
        self.data = data

    def json(self):
        return {"code": "0", "data": self.data}


def fake_okx(monkeypatch, newest_ms, total, calls):
    """OKX endpoint with `total` daily candles, newest first, 100 per page."""
    rows = [[str(newest_ms - i * DAY_MS), "1", "2", "0.5", "1.5", "10"] for i in range(total)]

    def get(url, params, **_):
        calls.append(params)
        after = params.get("after")
        page = [r for r in rows if after is None or int(r[0]) < int(after)]
        return FakeResponse(page[:100])

    monkeypatch.setattr(p.requests, "get", get)
    monkeypatch.setattr(p.time, "sleep", lambda _: None)


def candles(day="2026-01-01", exchange="Binance", symbol="BTC/USDT"):
    return pd.DataFrame({"timestamp": pd.to_datetime([day], utc=True), "open": [1.0], "high": [2.0], "low": [0.5],
                         "close": [1.5], "volume": [10.0], "symbol": [symbol], "exchange": [exchange]})


@pytest.fixture
def offline(monkeypatch):
    """Pipeline with a working fake database and no network; returns the recorded writes."""
    writes = []
    monkeypatch.setattr(p, "test_db_connection", lambda: True)
    monkeypatch.setattr(p, "get_last_timestamp", lambda e, s: datetime(2026, 1, 2, tzinfo=timezone.utc))
    monkeypatch.setattr(p, "load_ohlcv_since", lambda e, s, since: candles(exchange=e, symbol=s))
    monkeypatch.setattr(p, "fetch_usdkrw_timeseries", lambda a, b: pd.DataFrame(
        {"USDKRW": [1400.0]}, index=pd.DatetimeIndex(pd.to_datetime(["2026-01-01"], utc=True), name="date")))
    for cls, exch in ((p.BinanceFetcher, "Binance"), (p.BybitFetcher, "Bybit"), (p.OKXFetcher, "OKX"),
                      (p.CoinbaseFetcher, "Coinbase"), (p.CryptoComFetcher, "Crypto.com"),
                      (p.HyperliquidFetcher, "Hyperliquid"), (p.BitgetFetcher, "Bitget"), (p.MEXCFetcher, "MEXC")):
        monkeypatch.setattr(cls, "fetch", staticmethod(lambda s, exch=exch, **_: candles(exchange=exch, symbol=s)))
    monkeypatch.setattr(p.UpbitFetcher, "fetch_days", staticmethod(lambda s, **_: candles(exchange="Upbit", symbol=s)))
    for name in ("upsert_ohlcv", "upsert_aggregated", "upsert_weights", "upsert_premiums"):
        monkeypatch.setattr(p, name, lambda *a, _n=name: writes.append(_n))
    return writes


def test_okx_requests_utc_candles_and_pages_past_the_recent_ones(monkeypatch):
    calls = []
    newest = p.to_ms(datetime(2026, 11, 26, tzinfo=timezone.utc))
    fake_okx(monkeypatch, newest, 398, calls)
    df = p.OKXFetcher.fetch("BTC/USDT", start_ms=newest - 369 * DAY_MS)
    assert {c["bar"] for c in calls} == {"1Dutc"}
    assert len(df) == 370
    assert (df["timestamp"].dt.hour == 0).all()


def test_pipeline_asks_okx_for_utc_candles(offline, monkeypatch):
    seen = []
    monkeypatch.setattr(p.OKXFetcher, "fetch", staticmethod(
        lambda s, **kw: seen.append(kw["interval"]) or candles(exchange="OKX", symbol=s)))
    assert p.main() == 0
    assert seen == ["1Dutc", "1Dutc"]


def test_refetch_starts_at_midnight_even_after_a_misdated_candle():
    expected = datetime(2026, 11, 24, tzinfo=timezone.utc)
    assert p.refetch_start(datetime(2026, 11, 25, 16, tzinfo=timezone.utc)) == expected
    assert p.refetch_start(datetime(2026, 11, 25, tzinfo=timezone.utc)) == expected


def test_success_exits_zero_and_keeps_the_completion_line(offline, capsys):
    assert p.main() == 0
    assert "BTC Spot Data Pipeline - Complete" in capsys.readouterr().out
    assert {"upsert_ohlcv", "upsert_aggregated", "upsert_weights", "upsert_premiums"} == set(offline)


@pytest.mark.parametrize("name", ["get_last_timestamp", "load_ohlcv_since", "upsert_ohlcv", "upsert_premiums",
                                  "upsert_aggregated", "upsert_weights"])
def test_any_database_failure_exits_nonzero(offline, monkeypatch, capsys, name):
    def fail(*_):
        raise p.DatabaseError(name)
    monkeypatch.setattr(p, name, fail)
    if name == "load_ohlcv_since":  # only reached when an exchange returned nothing
        monkeypatch.setattr(p.BinanceFetcher, "fetch", staticmethod(lambda s, **_: pd.DataFrame()))
    assert p.main() == 1
    assert "Pipeline - Complete" not in capsys.readouterr().out


def test_one_exchange_down_is_not_a_failure(offline, monkeypatch):
    def fail(*_, **__):
        raise ConnectionError("exchange down")
    monkeypatch.setattr(p.HyperliquidFetcher, "fetch", staticmethod(fail))
    assert p.main() == 0


@pytest.mark.parametrize("name,args", [
    ("upsert_ohlcv", (candles(), "OKX", "BTC/USDT")), ("upsert_aggregated", (candles(),)),
    ("upsert_weights", (candles(),)), ("upsert_premiums", (None, None)),
    ("get_last_timestamp", ("OKX", "BTC/USDT")),
    ("load_ohlcv_since", ("OKX", "BTC/USDT", datetime(2026, 1, 1, tzinfo=timezone.utc))),
])
def test_database_functions_hide_the_driver_message(monkeypatch, name, args):
    def fail():
        raise psycopg2.OperationalError(f'invalid port "{SECRET}@host" in connection string')
    monkeypatch.setattr(p, "get_db_connection", fail)
    with pytest.raises(p.DatabaseError) as err:
        getattr(p, name)(*args)
    assert SECRET not in str(err.value)
    assert err.value.__suppress_context__  # a traceback must not chain the original message


@pytest.mark.parametrize("url", [
    f"postgresql://postgres:{SECRET}@127.0.0.1:1/postgres?connect_timeout=2",
    f"postgresql://postgres:{SECRET}/x@127.0.0.1:1/postgres",  # unescaped slash: libpq quotes the password
])
def test_script_exits_nonzero_without_leaking_the_url(url):
    r = subprocess.run([sys.executable, os.path.join(ROOT, "btc_spot_pipeline.py")], capture_output=True, text=True,
                       timeout=60, env={**os.environ, "DATABASE_URL": url, "PYTHONIOENCODING": "utf-8"})
    output = r.stdout + r.stderr
    assert r.returncode == 1, output
    assert "Connection FAILED" in output
    for fragment in (SECRET, SECRET[:6], "postgres:", "127.0.0.1"):
        assert fragment not in output
