import json

import pytest

import lambda_dispatcher as d


# ─── helpers ────────────────────────────────────────────────────────────────
def sym(name, status="TRADING", utype="COIN", quote="USDT", ctype="PERPETUAL"):
    """One fake exchangeInfo symbol. utype=None leaves the underlyingType key out."""
    s = {"symbol": name, "status": status, "quoteAsset": quote, "contractType": ctype}
    if utype is not None:
        s["underlyingType"] = utype
    return s


FAKE_EXCHANGE_INFO = {"symbols": [
    sym("ETHUSDT"),                                           # keep (out of order on purpose)
    sym("BTCUSDT"),                                           # keep
    sym("PREDICTUSDT", utype="PREMARKET"),                    # drop: pre-market, no index price
    sym("OLDUSDT", status="SETTLING"),                        # keep only when SETTLING asked
    sym("OLDPREUSDT", status="SETTLING", utype="PREMARKET"),  # drop: pre-market
    sym("NOTYPEUSDT", utype=None),                            # drop: no underlyingType key
    sym("ETHBUSD", quote="BUSD"),                             # drop: not USDT
    sym("BTCUSDT_261225", ctype="CURRENT_QUARTER"),           # drop: not perpetual
    sym("NEWUSDT", status="PENDING_TRADING"),                 # drop: status never asked for
]}


@pytest.fixture
def fake_exchange_info(monkeypatch):
    """Make get_json return FAKE_EXCHANGE_INFO instead of calling Binance."""
    monkeypatch.setattr(d, "get_json", lambda session, url, **kwargs: FAKE_EXCHANGE_INFO)


def symbols_for(statuses):
    return [s["symbol"] for s in d.fetch_symbols(None, set(statuses))]


class FakeSQS:
    """Records every send_message_batch call. Ids listed in fail_ids are reported as Failed."""

    def __init__(self, fail_ids=()):
        self.calls = []
        self.fail_ids = set(fail_ids)

    def send_message_batch(self, QueueUrl, Entries):
        self.calls.append(Entries)
        failed = [{"Id": e["Id"], "Code": "TestError", "Message": "rejected"}
                  for e in Entries if e["Id"] in self.fail_ids]
        return {"Successful": [], "Failed": failed}


# ─── parse_statuses ─────────────────────────────────────────────────────────
def test_scheduled_event_defaults_to_trading():
    assert d.parse_statuses({}) == {"TRADING"}


def test_settling_backfill_event():
    assert d.parse_statuses({"statuses": ["SETTLING"]}) == {"SETTLING"}


@pytest.mark.parametrize("bad", [["SETTLED"], [], "SETTLING", None])
def test_bad_statuses_raise(bad):
    with pytest.raises(ValueError):
        d.parse_statuses({"statuses": bad})


# ─── fetch_symbols ──────────────────────────────────────────────────────────
def test_trading_returns_only_coin_usdt_perps_sorted(fake_exchange_info):
    assert symbols_for(["TRADING"]) == ["BTCUSDT", "ETHUSDT"]


def test_settling_returns_only_delisted_coin_perps(fake_exchange_info):
    assert symbols_for(["SETTLING"]) == ["OLDUSDT"]


def test_both_statuses(fake_exchange_info):
    assert symbols_for(["TRADING", "SETTLING"]) == ["BTCUSDT", "ETHUSDT", "OLDUSDT"]


def test_premarket_is_excluded(fake_exchange_info):
    got = symbols_for(["TRADING", "SETTLING"])
    assert "PREDICTUSDT" not in got
    assert "OLDPREUSDT" not in got


def test_missing_underlying_type_is_excluded(fake_exchange_info):
    # Pins current behaviour: a symbol without underlyingType is dropped silently.
    assert "NOTYPEUSDT" not in symbols_for(["TRADING"])


def test_returns_symbol_and_status_only(fake_exchange_info):
    assert d.fetch_symbols(None, {"SETTLING"}) == [{"symbol": "OLDUSDT", "status": "SETTLING"}]


def test_no_matching_symbols_raises(monkeypatch):
    only_premarket = {"symbols": [sym("PREDICTUSDT", utype="PREMARKET")]}
    monkeypatch.setattr(d, "get_json", lambda session, url, **kwargs: only_premarket)
    with pytest.raises(ValueError, match="no COIN USDT perpetual"):
        d.fetch_symbols(None, {"TRADING"})


# ─── build_messages ─────────────────────────────────────────────────────────
def test_skip_derivatives_only_for_settling():
    messages = d.build_messages([
        {"symbol": "BTCUSDT", "status": "TRADING"},
        {"symbol": "OLDUSDT", "status": "SETTLING"},
    ])
    assert messages == [
        {"symbol": "BTCUSDT", "status": "TRADING", "skip_derivatives": False},
        {"symbol": "OLDUSDT", "status": "SETTLING", "skip_derivatives": True},
    ]


# ─── send_messages ──────────────────────────────────────────────────────────
def make_messages(n):
    return [{"symbol": f"S{i:02d}USDT", "status": "TRADING", "skip_derivatives": False}
            for i in range(n)]


def test_sends_in_batches_of_10():
    sqs = FakeSQS()
    sent = d.send_messages(sqs, "queue", make_messages(23))

    assert sent == 23
    assert [len(batch) for batch in sqs.calls] == [10, 10, 3]


def test_every_message_is_sent_once_as_json():
    sqs = FakeSQS()
    messages = make_messages(23)
    d.send_messages(sqs, "queue", messages)

    bodies = [json.loads(e["MessageBody"]) for batch in sqs.calls for e in batch]
    assert bodies == messages


def test_rejected_message_raises_with_symbol_but_others_still_sent():
    sqs = FakeSQS(fail_ids={"3"})  # Id "3" is rejected in every batch
    with pytest.raises(RuntimeError) as err:
        d.send_messages(sqs, "queue", make_messages(15))

    assert len(sqs.calls) == 2  # kept going after the first batch had a failure
    # Ids restart at 0 per batch: Id "3" is S03 in batch 1 and S13 in batch 2
    assert "S03USDT" in str(err.value)
    assert "S13USDT" in str(err.value)
    assert "2 of 15" in str(err.value)


# ─── lambda_handler ─────────────────────────────────────────────────────────
def test_handler_scheduled_run(fake_exchange_info, monkeypatch):
    sqs = FakeSQS()
    monkeypatch.setattr(d, "sqs", sqs)

    result = d.lambda_handler({}, None)

    assert result == {"statuses": ["TRADING"], "sent": 2}
    bodies = [json.loads(e["MessageBody"]) for batch in sqs.calls for e in batch]
    assert [b["symbol"] for b in bodies] == ["BTCUSDT", "ETHUSDT"]


def test_handler_none_event_is_treated_as_scheduled(fake_exchange_info, monkeypatch):
    monkeypatch.setattr(d, "sqs", FakeSQS())
    assert d.lambda_handler(None, None)["statuses"] == ["TRADING"]
