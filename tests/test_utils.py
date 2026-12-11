import pytest

import utils

FAR_FUTURE_MS = 4133404800000  # 2100-12-25: a live perpetual has no real delivery date
DELISTED_MS = 1735689600000    # 2025-01-01


# ─── helpers ────────────────────────────────────────────────────────────────
def sym(name, status="TRADING", utype="COIN", quote="USDT", ctype="PERPETUAL", delivery=FAR_FUTURE_MS):
    """One fake exchangeInfo symbol. utype=None leaves the underlyingType key out."""
    s = {"symbol": name, "status": status, "quoteAsset": quote, "contractType": ctype, "deliveryDate": delivery}
    if utype is not None:
        s["underlyingType"] = utype
    return s


FAKE_EXCHANGE_INFO = {"symbols": [
    sym("ETHUSDT"),                                                     # keep (out of order on purpose)
    sym("BTCUSDT"),                                                     # keep
    sym("PREDICTUSDT", utype="PREMARKET"),                              # drop: pre-market, no index price
    sym("OLDUSDT", status="SETTLING", delivery=DELISTED_MS),            # keep only when SETTLING asked
    sym("OLDPREUSDT", status="SETTLING", utype="PREMARKET"),            # drop: pre-market
    sym("NOTYPEUSDT", utype=None),                                      # drop: no underlyingType key
    sym("ETHBUSD", quote="BUSD"),                                       # drop: not USDT
    sym("BTCUSDC", quote="USDC"),                                       # drop by default, keep with quote_asset="USDC"
    sym("BTCUSDT_261225", ctype="CURRENT_QUARTER"),                     # drop: not perpetual
    sym("NEWUSDT", status="PENDING_TRADING"),                           # drop: status never asked for
]}


@pytest.fixture
def fake_exchange_info(monkeypatch):
    """Make get_json return FAKE_EXCHANGE_INFO instead of calling Binance, and record the URL."""
    urls = []

    def fake_get_json(session, url, **kwargs):
        urls.append(url)
        return FAKE_EXCHANGE_INFO

    monkeypatch.setattr(utils, "get_json", fake_get_json)
    return urls


def symbols_for(statuses, **filters):
    return [s["symbol"] for s in utils.fetch_symbols(None, set(statuses), **filters)]


# ─── fetch_symbols ──────────────────────────────────────────────────────────
def test_calls_exchange_info(fake_exchange_info):
    utils.fetch_symbols(None, {"TRADING"})
    assert fake_exchange_info == ["https://fapi.binance.com/fapi/v1/exchangeInfo"]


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


def test_filters_can_be_overridden(fake_exchange_info):
    assert symbols_for(["TRADING"], quote_asset="USDC") == ["BTCUSDC"]
    assert symbols_for(["TRADING"], contract_type="CURRENT_QUARTER") == ["BTCUSDT_261225"]
    assert symbols_for(["TRADING"], underlying_type="PREMARKET") == ["PREDICTUSDT"]


def test_returns_symbol_status_and_delivery_date(fake_exchange_info):
    assert utils.fetch_symbols(None, {"SETTLING"}) == [
        {"symbol": "OLDUSDT", "status": "SETTLING", "deliveryDate": DELISTED_MS}
    ]


def test_no_matching_symbols_raises_naming_the_filters(monkeypatch):
    only_premarket = {"symbols": [sym("PREDICTUSDT", utype="PREMARKET")]}
    monkeypatch.setattr(utils, "get_json", lambda session, url, **kwargs: only_premarket)

    with pytest.raises(ValueError, match=r"no COIN USDT PERPETUAL symbols with status \['TRADING'\]"):
        utils.fetch_symbols(None, {"TRADING"})

    with pytest.raises(ValueError, match="no COIN USDC PERPETUAL"):
        utils.fetch_symbols(None, {"TRADING"}, quote_asset="USDC")

    with pytest.raises(ValueError, match="no INDEX USDT CURRENT_QUARTER"):
        utils.fetch_symbols(None, {"TRADING"}, contract_type="CURRENT_QUARTER", underlying_type="INDEX")
