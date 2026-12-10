# Event (all optional):
#   {}                          -> scheduled run, TRADING symbols only
#   {"statuses": ["SETTLING"]}  -> one-time backfill of delisted symbols

import os
import json

import boto3
from utils import make_session, get_json

# Read from Lambda environment variables
QUEUE_URL = os.environ["QUEUE_URL"]

EXCHANGE_INFO_URL = "https://fapi.binance.com/fapi/v1/exchangeInfo"

# TRADING = live, SETTLING = delisted (deliveryDate = delisting time).
# PENDING_TRADING is not allowed: it has no trades, so there is no data to fetch.
ALLOWED_STATUSES = {"TRADING", "SETTLING"}
DEFAULT_STATUSES = ["TRADING"]  # a scheduled EventBridge event has no "statuses" key

SQS_BATCH_MAX = 10  # SQS accepts at most 10 messages per send_message_batch call

# Created once at module level, reused across warm invocations
sqs = boto3.client("sqs")
session = make_session()


def parse_statuses(event):
    """
    Return the set of statuses to dispatch, from the event.
    Raise on a typo instead of silently dispatching nothing.
    """
    statuses = event.get("statuses", DEFAULT_STATUSES)

    if not isinstance(statuses, list) or not statuses:
        raise ValueError(f'"statuses" must be a non-empty list, e.g. ["SETTLING"], got {statuses!r}')

    unknown = set(statuses) - ALLOWED_STATUSES
    if unknown:
        raise ValueError(f"unknown statuses {sorted(unknown)}, allowed {sorted(ALLOWED_STATUSES)}")

    return set(statuses)


def fetch_symbols(session, statuses, url=EXCHANGE_INFO_URL):
    """
    fetch symbol list from binance API [/fapi/v1/exchangeInfo]
    Return [{"symbol", "status"}] for COIN USDT perpetuals whose status is in statuses, sorted by symbol
    """
    data = get_json(session, url)

    symbols = [
        {"symbol": s["symbol"], "status": s["status"]}
        for s in data["symbols"]
        if s.get("quoteAsset") == "USDT" and s.get("contractType") == "PERPETUAL" and s.get("underlyingType") == "COIN"
        and s.get("status") in statuses
    ]

    # An empty list would make the dispatcher send nothing and look successful
    if not symbols:
        raise ValueError(f"exchangeInfo returned no COIN USDT perpetual symbols with status {sorted(statuses)}")

    return sorted(symbols, key=lambda s: s["symbol"])


def build_messages(symbols):
    """One message per symbol. Derivatives of delisted symbols come from scripts/backfill_derivatives.py."""
    return [
        {
            "symbol": s["symbol"],
            "status": s["status"],
            "skip_derivatives": s["status"] == "SETTLING",
        }
        for s in symbols
    ]


def send_messages(sqs, queue_url, messages):
    """
    Send messages to SQS in batches of 10.
    Keep going after a rejected message so the others still get processed, then raise.
    """
    failed = []
    for i in range(0, len(messages), SQS_BATCH_MAX):
        chunk = messages[i:i + SQS_BATCH_MAX]
        entries = [{"Id": str(j), "MessageBody": json.dumps(m)} for j, m in enumerate(chunk)]

        response = sqs.send_message_batch(QueueUrl=queue_url, Entries=entries)

        # send_message_batch does NOT raise when some messages are rejected:
        # they are only listed under "Failed", so check it explicitly.
        for f in response.get("Failed", []):
            symbol = chunk[int(f["Id"])]["symbol"]
            failed.append(f"{symbol}: {f.get('Code')} {f.get('Message')}")

    if failed:
        raise RuntimeError(f"{len(failed)} of {len(messages)} messages not sent: {failed}")

    return len(messages)


# ─── Lambda entry point ──────────────────────────────────────────────────────
def lambda_handler(event, context):
    statuses = parse_statuses(event or {})
    symbols = fetch_symbols(session, statuses)

    messages = build_messages(symbols)
    sent = send_messages(sqs, QUEUE_URL, messages)

    # The symbol list goes to CloudWatch Logs, so a gap found later can be traced to this run
    print(f"Dispatched {sent} symbols, statuses={sorted(statuses)}: {[m['symbol'] for m in messages]}")
    return {"statuses": sorted(statuses), "sent": sent}
