"""
One-off: load klines and funding history of dead coins from the Binance public archive into S3.

Why: exchangeInfo no longer lists these coins, so neither the dispatcher nor
backfill_derivatives.py can see them. Without them a backtest only knows the survivors.

    python scripts/backfill_dead_coins.py --symbols LUNAUSDT --dry-run   # download and check only
    python scripts/backfill_dead_coins.py                                # all coins, writes to S3

Running it again is safe: rows are upserted, so nothing is duplicated.
"""
import argparse
import io
import sys
import time
import traceback
import xml.etree.ElementTree as ET
import zipfile

import pandas as pd

# Importing backfill_derivatives also puts src/ on sys.path, so it must come before utils and endpoints
from backfill_derivatives import (
    BUCKET_URL, S3_NS, download, get_variables, lambda_function, s3, verify_checksum,
)
from endpoints import FUNDING_RATE_SCHEMA, KLINES_SCHEMA
from utils import calculate_period_ms, make_session, upsert_to_s3

ARCHIVE_URL = "https://data.binance.vision"
MAX_ATTEMPTS = 3
HOUR_MS = 3_600_000

# {symbol: last month to load, or None for every month in the archive}
# ANT, MDT and NU: Binance reused these names in 2026, so stop before the second life.
# Relisted coins (ICPUSDT, LITUSDT, ...) are left out on purpose: their old rows would land in the
# same symbol= folder as the new ones, and for a reused name that mixes two different assets.
DEAD_COINS = {
    "1000BTTCUSDT": None, "AERGOUSDT": None, "AKROUSDT": None, "ANCUSDT": None,
    "ANTUSDT": "2024-05", "AUDIOUSDT": None, "BDXNUSDT": None, "BTCSTUSDT": None,
    "BTSUSDT": None, "BTTUSDT": None, "BZRXUSDT": None, "COCOSUSDT": None,
    "DODOUSDT": None, "EOSUSDT": None, "FRONTUSDT": None, "GALUSDT": None,
    "HNTUSDT": None, "KEEPUSDT": None, "LENDUSDT": None, "LUNAUSDT": None,
    "MATICUSDT": None, "MBLUSDT": None, "MDTUSDT": "2024-05", "NUUSDT": "2022-02",
    "RNDRUSDT": None, "SRMUSDT": None, "SXPUSDT": None, "TOMOUSDT": None,
    "YFIIUSDT": None,
}

# columns: names in file order. None = a column we don't store.
DATASETS = {
    "klines": {
        "folder": "data/futures/um/monthly/klines/{symbol}/{period}/",
        "file": "{symbol}-{period}-{month}",
        "columns": ["open_time", "open", "high", "low", "close", "volume", "close_time",
                    "quote_volume", "num_trades", "taker_buy_base", "taker_buy_quote", None],
        "time_field": "open_time",
        "schema": KLINES_SCHEMA,
    },
    "fundingRate": {
        "folder": "data/futures/um/monthly/fundingRate/{symbol}/",
        "file": "{symbol}-fundingRate-{month}",
        "columns": ["fundingTime", None, "fundingRate"],
        "time_field": "fundingTime",
        "schema": FUNDING_RATE_SCHEMA,
    },
}


def select_coins(wanted):
    """Return the coins to run: all of DEAD_COINS, or only those named in wanted (from --symbols)."""
    if not wanted:
        return list(DEAD_COINS)
    unknown = sorted(set(wanted) - set(DEAD_COINS))
    if unknown:
        raise ValueError(f"--symbols not in DEAD_COINS: {unknown}")
    return [s for s in DEAD_COINS if s in wanted]


def list_months(session, dataset, symbol, period):
    """Return the months ("2022-05") the archive has for this symbol, up to its limit in DEAD_COINS."""
    prefix = DATASETS[dataset]["folder"].format(symbol=symbol, period=period)
    response = session.get(BUCKET_URL, params={"delimiter": "/", "prefix": prefix}, timeout=30)
    response.raise_for_status()
    root = ET.fromstring(response.content)
    # One page holds 1000 keys, over 40 years of monthly files, so there is no second page to read
    keys = [key.text for key in root.findall("s3:Contents/s3:Key", S3_NS)]
    months = sorted(k.removesuffix(".zip")[-7:] for k in keys if k.endswith(".zip"))
    last_month = DEAD_COINS[symbol]
    return [m for m in months if last_month is None or m <= last_month]


def fetch_zip(session, url):
    """Download a zip and verify it against its .CHECKSUM file. Raise if it keeps failing."""
    checksum = download(session, f"{url}.CHECKSUM")
    if checksum is None:
        raise FileNotFoundError(f"no checksum file for {url}")
    for attempt in range(1, MAX_ATTEMPTS + 1):
        response = download(session, url)
        if response is None:
            raise FileNotFoundError(url)
        if verify_checksum(response.content, checksum.text, url.split("/")[-1]):
            return response.content
        print(f"Checksum mismatch for {url} (attempt {attempt})")
        time.sleep(2)
    raise RuntimeError(f"Checksum failed {MAX_ATTEMPTS} times for {url}")


def parse_zip(zip_bytes, csv_name, columns):
    """Read the CSV in the zip as text columns. Old files have no header row, newer ones do."""
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        with zf.open(csv_name) as csv_file:
            df = pd.read_csv(csv_file, header=None, dtype=str)
    if df.shape[1] != len(columns):
        raise ValueError(f"{csv_name}: {df.shape[1]} columns, expected {len(columns)}")
    if not df.iloc[0, 0].isdigit():     # the first cell is a timestamp, unless it is a header
        df = df.iloc[1:]
    df.columns = [c if c else f"_skip{i}" for i, c in enumerate(columns)]
    return df[[c for c in columns if c]]


def check_month(df, time_field, month, csv_name):
    """Raise if a time is outside the file's month: a wrong file, or a unit that is not ms."""
    start = pd.Timestamp(f"{month}-01", tz="UTC")
    end = start + pd.DateOffset(months=1)
    ts = df[time_field].astype("int64")
    # 1 hour of slack because funding times are a few ms off the exact hour
    if ts.min() < start.value // 10**6 - HOUR_MS or ts.max() > end.value // 10**6 + HOUR_MS:
        raise ValueError(f"{csv_name}: times {ts.min()} to {ts.max()} are outside {month}")


def to_schema(df, schema, time_field):
    """Cast to the endpoint's columns and types. Nullable columns the archive lacks become null."""
    absent = [c for c, (_, nullable) in schema.items() if c not in df.columns and not nullable]
    if absent:
        raise ValueError(f"missing columns: {absent}")
    df = df.reindex(columns=list(schema))
    for col, (dtype, nullable) in schema.items():
        if dtype != "string":
            df[col] = pd.to_numeric(df[col])
        if not nullable and df[col].isna().any():
            raise ValueError(f"column {col} has null values but is not nullable")
        df[col] = df[col].astype(dtype)
    return df.drop_duplicates(subset=time_field, keep="last").sort_values(time_field, ignore_index=True)


def fetch_history(session, dataset, symbol, period):
    """Download every month of one dataset for one symbol. Return (DataFrame, months)."""
    spec = DATASETS[dataset]
    months = list_months(session, dataset, symbol, period)
    if not months:
        raise ValueError(f"no {dataset} files in the archive")
    frames = []
    for month in months:
        name = spec["file"].format(symbol=symbol, period=period, month=month)
        folder = spec["folder"].format(symbol=symbol, period=period)
        df = parse_zip(fetch_zip(session, f"{ARCHIVE_URL}/{folder}{name}.zip"), f"{name}.csv", spec["columns"])
        check_month(df, spec["time_field"], month, name)
        frames.append(df)
        time.sleep(0.1)
    df = pd.concat(frames, ignore_index=True)
    df["symbol"] = symbol       # fundingRate stores it; to_schema drops it for klines
    return to_schema(df, spec["schema"], spec["time_field"]), months


def write_years(dataset, symbol, df, s3_bucket, s3_prefix):
    """Upsert into one Parquet file per year, the layout the collector uses."""
    time_field = DATASETS[dataset]["time_field"]
    years = pd.to_datetime(df[time_field], unit="ms", utc=True).dt.year
    for year, group in df.groupby(years):
        key = f"{s3_prefix}/endpoint={dataset}/symbol={symbol}/year={year}/data.parquet"
        total = upsert_to_s3(s3, s3_bucket, key, group, time_field)
        print(f"{symbol} {dataset} {year}: wrote {len(group)} rows, file now {total} rows")


def describe(symbol, data, period_ms):
    """Print what was downloaded, so a hole is visible before and after the upload."""
    when = lambda ms: f"{pd.to_datetime(ms, unit='ms', utc=True):%Y-%m-%d %H:%M}"
    (klines, kline_months), (funding, funding_months) = data["klines"], data["fundingRate"]
    traded = klines[klines["volume"] > 0]
    gaps = int((klines["open_time"].diff().dropna() > period_ms).sum())
    print(f"{symbol} klines: {len(klines)} rows, {len(traded)} with volume, "
          f"traded {when(traded['open_time'].min())} to {when(traded['open_time'].max())}, "
          f"last traded close {traded['close'].iloc[-1]}, gaps {gaps}")
    print(f"{symbol} fundingRate: {len(funding)} rows, "
          f"{when(funding['fundingTime'].min())} to {when(funding['fundingTime'].max())}, "
          f"months without a file: {sorted(set(kline_months) - set(funding_months))}")


def main():
    parser = argparse.ArgumentParser(description="Backfill klines and funding of dead coins into S3.")
    parser.add_argument("--symbols", help="comma-separated coins from DEAD_COINS (default: all)")
    parser.add_argument("--dry-run", action="store_true", help="download and check, write nothing to S3")
    args = parser.parse_args()
    wanted = [x.strip().upper() for x in args.symbols.split(",") if x.strip()] if args.symbols else None
    coins = select_coins(wanted)

    s3_bucket, s3_prefix, period = get_variables(lambda_function)
    period_ms = calculate_period_ms(period)
    print(f"{len(coins)} coins, period {period}{', DRY RUN' if args.dry_run else ''}: {coins}")

    failed = []
    with make_session() as session:
        for symbol in coins:
            try:
                # Download everything first: a failed download then leaves no half-written coin
                data = {d: fetch_history(session, d, symbol, period) for d in DATASETS}
                describe(symbol, data, period_ms)
                if not args.dry_run:
                    for dataset, (df, _) in data.items():
                        write_years(dataset, symbol, df, s3_bucket, s3_prefix)
            except Exception as e:
                print(f"{symbol}: FAILED — {e}")
                traceback.print_exc()
                failed.append(symbol)

    print(f"Failed symbols: {failed}")
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
