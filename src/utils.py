import pandas as pd
import io
from urllib3 import Retry
import requests

def make_session(total=3, backoff_factor=1):
    retry = Retry(total= total, 
            backoff_factor= backoff_factor, 
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"],
            raise_on_status=False
            )
    session = requests.Session()
    session.mount("https://", requests.adapters.HTTPAdapter(max_retries=retry))
    return session

WEIGHT_HEADER = "X-MBX-USED-WEIGHT-1M"
EXCHANGE_INFO_URL = "https://fapi.binance.com/fapi/v1/exchangeInfo"

def get_json(session, url, params=None):
    response = session.get(url, params=params, timeout=10)

    # requests matches header names case-insensitively; "n/a" if Binance did not send it
    used_weight = response.headers.get(WEIGHT_HEADER, "n/a")
    print(f"[weight] {url.split('/')[-1]} used_1m={used_weight} status={response.status_code}")

    if response.status_code != 200:
        raise Exception(f"HTTP {response.status_code} used_1m={used_weight} - {response.text[:200]}")

    return response.json()

def fetch_symbols(session, statuses, quote_asset="USDT", contract_type="PERPETUAL", underlying_type="COIN"):
    """
    Fetch the symbol list from Binance [/fapi/v1/exchangeInfo].
    Return [{"symbol", "status", "deliveryDate"}] for symbols that match the filters and whose
    status is in statuses, sorted by symbol. deliveryDate is in ms; for SETTLING it is the delisting time.

    The defaults are the project's universe. The dispatcher and the backfill script both rely on
    them, so change them here, not in the callers.
      quote_asset:     USDT (also USDC)
      contract_type:   PERPETUAL (also CURRENT_QUARTER, NEXT_QUARTER, ...)
      underlying_type: COIN (also INDEX, PREMARKET, ...)
    """
    data = get_json(session, EXCHANGE_INFO_URL)

    symbols = [
        {"symbol": s["symbol"], "status": s["status"], "deliveryDate": s["deliveryDate"]}
        for s in data["symbols"]
        if s.get("quoteAsset") == quote_asset
        and s.get("contractType") == contract_type
        and s.get("underlyingType") == underlying_type
        and s.get("status") in statuses
    ]

    # An empty list would make the dispatcher send nothing and look successful
    if not symbols:
        raise ValueError(
            f"exchangeInfo returned no {underlying_type} {quote_asset} {contract_type} symbols "
            f"with status {sorted(statuses)}"
        )

    return sorted(symbols, key=lambda s: s["symbol"])


def calculate_period_ms(period):
    if period is None:
        return None

    unit = period[-1]        # last character: 'm', 'h', 'd'
    value = int(period[:-1]) # everything before it: '15', '1', '4'

    unit_ms = {
        'm': 60 * 1000,           # minute
        'h': 60 * 60 * 1000,      # hour
        'd': 24 * 60 * 60 * 1000, # day
    }
    return value * unit_ms[unit]

def upsert_to_s3(s3, bucket, key, new_df, time_field):
    """
    Merge new_df into the Parquet file at key 
    (newest wins on duplicate time_field) and write it back.
    """
    try:
        obj = s3.get_object(Bucket=bucket, Key=key)
        existing = pd.read_parquet(io.BytesIO(obj["Body"].read()))

        combined = pd.concat([existing, new_df])
        combined = combined.drop_duplicates(subset=time_field, keep="last").sort_values(time_field)

    except s3.exceptions.NoSuchKey:
        combined = new_df  # First write — no existing file

    buf = io.BytesIO()
    combined.to_parquet(buf, engine="pyarrow", index=False)
    buf.seek(0)

    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=buf.getvalue(),
        ContentType="application/octet-stream",
    )
    return len(combined)
