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

def get_json(session, url, params=None):
    response = session.get(url, params=params, timeout=10)

    # requests matches header names case-insensitively; "n/a" if Binance did not send it
    used_weight = response.headers.get(WEIGHT_HEADER, "n/a")
    print(f"[weight] {url.split('/')[-1]} used_1m={used_weight} status={response.status_code}")

    if response.status_code != 200:
        raise Exception(f"HTTP {response.status_code} used_1m={used_weight} - {response.text[:200]}")

    return response.json()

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
