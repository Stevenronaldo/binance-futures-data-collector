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
