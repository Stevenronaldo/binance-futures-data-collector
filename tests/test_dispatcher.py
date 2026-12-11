import json

import pytest

import lambda_dispatcher as d


# ─── helpers ────────────────────────────────────────────────────────────────
# fetch_symbols itself is tested in test_utils.py. Here it is replaced by a fake,
# so these tests only check how the dispatcher uses its result.
FAKE_SYMBOLS = [
    {"symbol": "BTCUSDT", "status": "TRADING", "deliveryDate": 4133404800000},
    {"symbol": "ETHUSDT", "status": "TRADING", "deliveryDate": 4133404800000},
]


@pytest.fixture
def fake_fetch_symbols(monkeypatch):
    """Replace fetch_symbols with a fake. Returns the list of statuses it was called with."""
    calls = []

    def fake(session, statuses):
        calls.append(statuses)
        return FAKE_SYMBOLS

    monkeypatch.setattr(d, "fetch_symbols", fake)
    return calls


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
def test_handler_scheduled_run(fake_fetch_symbols, monkeypatch):
    sqs = FakeSQS()
    monkeypatch.setattr(d, "sqs", sqs)

    result = d.lambda_handler({}, None)

    assert fake_fetch_symbols == [{"TRADING"}]
    assert result == {"statuses": ["TRADING"], "sent": 2}
    bodies = [json.loads(e["MessageBody"]) for batch in sqs.calls for e in batch]
    assert [b["symbol"] for b in bodies] == ["BTCUSDT", "ETHUSDT"]


def test_handler_none_event_is_treated_as_scheduled(fake_fetch_symbols, monkeypatch):
    monkeypatch.setattr(d, "sqs", FakeSQS())
    assert d.lambda_handler(None, None)["statuses"] == ["TRADING"]


def test_handler_passes_settling_and_leaves_delivery_date_out_of_messages(fake_fetch_symbols, monkeypatch):
    sqs = FakeSQS()
    monkeypatch.setattr(d, "sqs", sqs)

    d.lambda_handler({"statuses": ["SETTLING"]}, None)

    assert fake_fetch_symbols == [{"SETTLING"}]
    bodies = [json.loads(e["MessageBody"]) for batch in sqs.calls for e in batch]
    assert all(set(b) == {"symbol", "status", "skip_derivatives"} for b in bodies)
