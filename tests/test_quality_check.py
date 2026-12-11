from lambda_collector import quality_check
import pandas as pd
import pytest

HOUR = 3_600_000
NOW = 100 * HOUR  # a fixed "now", in ms

@pytest.fixture(autouse=True)
def frozen_clock(monkeypatch):
    monkeypatch.setattr("lambda_collector.time.time", lambda: NOW / 1000)

def test_no_issues_when_data_is_continuous_and_fresh():
    df = pd.DataFrame({"open_time": [97 * HOUR, 98 * HOUR, 99 * HOUR]})
    issues = quality_check("klines", "BTCUSDT", df, "open_time", HOUR, None, "TRADING")
    assert issues == []

def test_a_gap_in_between_timestamp():
    df = pd.DataFrame({"open_time": [95 * HOUR, 96 * HOUR, 99 * HOUR]})
    issues = quality_check("klines", "BTCUSDT", df, "open_time", HOUR, None, "TRADING")
    assert any("Quality: gap" in m for m in issues)
    assert not any("Quality: stale" in m for m in issues)

def test_gap_of_2_periods_is_flagged():
    df = pd.DataFrame({"open_time": [96 * HOUR, 98 * HOUR, 99 * HOUR]})
    issues = quality_check("klines", "BTCUSDT", df, "open_time", HOUR, None, "TRADING")
    assert sum("Quality: gap" in m for m in issues) == 1
    assert not any("Quality: stale" in m for m in issues)

def test_stale_timestamp():
    df = pd.DataFrame({"open_time": [90 * HOUR, 91 * HOUR, 92 * HOUR]})
    issues = quality_check("klines", "BTCUSDT", df, "open_time", HOUR, None, "TRADING")
    assert not any("Quality: gap" in m for m in issues)
    assert any("Quality: stale" in m for m in issues)

def test_staleness_limit_is_allowed():
    df = pd.DataFrame({"open_time": [96 * HOUR, 97 * HOUR, 98 * HOUR]})
    issues = quality_check("klines", "BTCUSDT", df, "open_time", HOUR, None, "TRADING")
    assert not any("Quality: gap" in m for m in issues)
    assert not any("Quality: stale" in m for m in issues)

def test_staleness_just_past_the_limit_is_stale():
    df = pd.DataFrame({"open_time": [96 * HOUR, 97 * HOUR]})
    issues = quality_check("klines", "BTCUSDT", df, "open_time", HOUR, None, "TRADING")
    assert not any("Quality: gap" in m for m in issues)
    assert any("Quality: stale" in m for m in issues)

def test_no_data():
    df = pd.DataFrame()
    issues = quality_check("klines", "BTCUSDT", df, "open_time", HOUR, None, "TRADING")
    assert any("Quality: no data" in m for m in issues)

def test_watermark_gap():
    df = pd.DataFrame({"open_time": [97 * HOUR, 98 * HOUR, 99 * HOUR]})
    issues = quality_check("klines", "BTCUSDT", df, "open_time", HOUR, 90 * HOUR, "TRADING")
    assert any("Quality: gap" in m for m in issues)
    assert not any("Quality: stale" in m for m in issues)

def test_funding_rate_max_gap_rules():
    df = pd.DataFrame({"fundingTime": [75 * HOUR, 83 * HOUR, 92 * HOUR]})
    issues = quality_check("fundingRate", "BTCUSDT", df, "fundingTime", None, None, "TRADING")
    assert sum("Quality: gap" in m for m in issues) == 1
    assert not any("Quality: stale" in m for m in issues)

def test_funding_rate_staleness_limit_is_allowed():
    df = pd.DataFrame({"fundingTime": [91 * HOUR]})
    issues = quality_check("fundingRate", "BTCUSDT", df, "fundingTime", None, None, "TRADING")
    assert not any("Quality: stale" in m for m in issues)

def test_funding_rate_just_past_the_limit_is_stale():
    df = pd.DataFrame({"fundingTime": [90 * HOUR]})
    issues = quality_check("fundingRate", "BTCUSDT", df, "fundingTime", None, None, "TRADING")
    assert any("Quality: stale" in m for m in issues)

def test_timestamp_jitter():
    df = pd.DataFrame({"open_time": [97 * HOUR, 98 * HOUR - 300_000, 99 * HOUR]})
    issues = quality_check("klines", "BTCUSDT", df, "open_time", HOUR, None, "TRADING")
    assert not any("Quality: gap" in m for m in issues)

# ─── Delisted (SETTLING) symbols: no staleness check, other checks still apply ───

def test_delisted_old_data_is_not_stale():
    df = pd.DataFrame({"open_time": [50 * HOUR, 51 * HOUR, 52 * HOUR]})
    issues = quality_check("klines", "OLDUSDT", df, "open_time", HOUR, None, "SETTLING")
    assert issues == []

def test_delisted_funding_rate_old_data_is_not_stale():
    df = pd.DataFrame({"fundingTime": [50 * HOUR]})
    issues = quality_check("fundingRate", "OLDUSDT", df, "fundingTime", None, None, "SETTLING")
    assert issues == []

def test_delisted_gap_is_still_flagged():
    df = pd.DataFrame({"open_time": [50 * HOUR, 55 * HOUR]})
    issues = quality_check("klines", "OLDUSDT", df, "open_time", HOUR, None, "SETTLING")
    assert sum("Quality: gap" in m for m in issues) == 1
    assert not any("Quality: stale" in m for m in issues)
