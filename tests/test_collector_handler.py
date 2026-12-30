import json

import pytest

import lambda_collector as c

DERIVATIVE_NAMES = [ep["name"] for ep in c.ENDPOINTS if ep["fetcher"] == "derivative"]
ALL_NAMES = [ep["name"] for ep in c.ENDPOINTS]


class FakeContext:
    def get_remaining_time_in_millis(self):
        return 900_000


@pytest.fixture
def fake_fetch_process(monkeypatch):
    """Replace fetch_process (S3 + Binance) with a fake. Returns (endpoint name, status) per call."""
    calls = []
    names = {ep["url"]: ep["name"] for ep in c.ENDPOINTS}

    def fake(session, url, symbol, fetch_func, time_field, period, schema, status):
        calls.append((names[url], status))
        return {"status": "ok"}, [], []

    monkeypatch.setattr(c, "fetch_process", fake)
    return calls


def sqs_event(body):
    return {"Records": [{"body": json.dumps(body)}]}


def test_trading_runs_every_endpoint(fake_fetch_process):
    c.lambda_handler(sqs_event({"symbol": "BTCUSDT", "status": "TRADING", "deliveryDate": 4133404800000}), FakeContext())
    assert fake_fetch_process == [(name, "TRADING") for name in ALL_NAMES]


def test_settling_skips_derivatives(fake_fetch_process):
    result = c.lambda_handler(sqs_event({"symbol": "OLDUSDT", "status": "SETTLING", "deliveryDate": 1735689600000}),
                              FakeContext())

    assert DERIVATIVE_NAMES  # guard: the test means nothing if no endpoint is a derivative
    assert fake_fetch_process == [(name, "SETTLING") for name in ALL_NAMES if name not in DERIVATIVE_NAMES]
    summary = json.loads(result["body"])["summary"]["OLDUSDT"]
    assert [n for n, v in summary.items() if v == {"status": "skipped"}] == DERIVATIVE_NAMES


@pytest.mark.parametrize("status", ["trading", "PENDING_TRADING", "", None, True])
def test_unknown_status_raises_before_fetching(fake_fetch_process, status):
    with pytest.raises(ValueError, match="unknown status"):
        c.lambda_handler(sqs_event({"symbol": "BTCUSDT", "status": status}), FakeContext())
    assert fake_fetch_process == []


def test_missing_status_raises(fake_fetch_process):
    with pytest.raises(KeyError):
        c.lambda_handler(sqs_event({"symbol": "BTCUSDT", "skip_derivatives": False}), FakeContext())
    assert fake_fetch_process == []


HOUR_MS = 3_600_000
JAN_2026_MS = 1_767_225_600_000  # 2026-01-01 00:00 UTC
FAR_FUTURE_MS = 4_102_444_800_000  # 2100-01-01 00:00 UTC
KLINE_ENDPOINTS = [ep for ep in c.ENDPOINTS if ep["fetcher"] == "fetch_kline_like"]


def kline(open_time):
    """One fake candle as Binance sends it: 12 values and no coin name."""
    close_time = open_time + HOUR_MS - 1
    return [open_time, "1.5", "2.0", "1.0", "1.7", "10", close_time, "17", 5, "4", "6", "0"]


@pytest.mark.parametrize("ep", KLINE_ENDPOINTS, ids=lambda ep: ep["name"])
def test_fetch_kline_like_adds_symbol_to_every_row(monkeypatch, ep):
    rows = [kline(JAN_2026_MS), kline(JAN_2026_MS + HOUR_MS)]
    monkeypatch.setattr(c, "get_json", lambda session, url, params: rows)

    df = c.fetch_kline_like(None, ep["url"], "BTCUSDT", period="1h")

    assert df["symbol"].tolist() == ["BTCUSDT", "BTCUSDT"]
    assert set(df.columns) == set(ep["schema"])


def test_fetch_kline_like_drops_unfinished_candle(monkeypatch):
    rows = [kline(JAN_2026_MS), kline(FAR_FUTURE_MS)]
    monkeypatch.setattr(c, "get_json", lambda session, url, params: rows)

    df = c.fetch_kline_like(None, KLINE_ENDPOINTS[0]["url"], "BTCUSDT", period="1h")

    assert df["open_time"].tolist() == [JAN_2026_MS]
