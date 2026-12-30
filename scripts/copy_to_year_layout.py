import argparse
import boto3
import pandas as pd
import io
from backfill_derivatives import get_variables, lambda_function

def parse_key(key):
    parts = key.split('/')
    prefix = parts[0]
    endpoint = next(p.split("=", 1)[1] for p in parts if p.startswith("endpoint="))
    symbol   = next(p.split("=", 1)[1] for p in parts if p.startswith("symbol="))
    year     = next(p.split("=", 1)[1] for p in parts if p.startswith("year="))

    return prefix,endpoint, symbol, year

def new_key(prefix, endpoint, symbol, year):
    return f"{prefix}/endpoint={endpoint}/year={year}/{symbol}.parquet"

def add_symbol(df, symbol):
    df.insert(0, 'symbol', symbol)
    df["symbol"] = df["symbol"].astype("string")
    return df

def list_parquet_keys(s3, bucket, prefix, symbols=None, years=None):
    """Yield every .parquet key under SRC_PREFIX, skipping watermarks."""
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if "/symbol=" not in key or not key.endswith("/data.parquet"):
                continue
            _, _, sym, year = parse_key(key)
            if symbols and sym not in symbols:
                continue
            if years and year not in years:
                continue
            yield key

def write_parquet(s3, bucket, key, df):
    buf = io.BytesIO()
    df.to_parquet(buf, engine="pyarrow", index=False)
    s3.put_object(Bucket=bucket, Key=key, Body=buf.getvalue(),
                  ContentType="application/octet-stream")
    
def migrate_data(s3, bucket, key, dry_run=False):
    prefix, endpoint, sym, year = parse_key(key)
    target_key = new_key(prefix, endpoint, sym, year)

    if dry_run:
        print(f"  Dry run: {key} -> {target_key}")
        return 
    
    if endpoint in ("klines", "indexPriceKlines"):
        obj = s3.get_object(Bucket=bucket, Key=key)                  # download
        df = pd.read_parquet(io.BytesIO(obj["Body"].read()))
        write_parquet(s3, bucket, target_key, add_symbol(df, sym))   # change + upload
    else:
        s3.copy_object(Bucket=bucket, Key=target_key,                # S3 copies it itself
                       CopySource={"Bucket": bucket, "Key": key})

    return
    
def main():
    parser = argparse.ArgumentParser(description="Change partitioning of parquet files from symbol to year")
    parser.add_argument("--symbols", help="comma-separated coins (default: all)")
    parser.add_argument("--years", help="comma-separated years, e.g. 2026,2027 (default: all)")
    parser.add_argument("--dry-run", action="store_true", help="download and check, write nothing to S3")
    args = parser.parse_args()
    symbols = [x.strip().upper() for x in args.symbols.split(",") if x.strip()] if args.symbols else None
    years = [x.strip() for x in args.years.split(",") if x.strip()] if args.years else None

    s3 = boto3.client("s3", region_name="ap-southeast-1")
    s3_bucket, s3_prefix, _ = get_variables(lambda_function)

    files = 0
    for key in list_parquet_keys(s3, s3_bucket, s3_prefix, symbols, years):
        migrate_data(s3, s3_bucket, key, dry_run=args.dry_run)
        files += 1
        if files % 100 == 0:
            print(f"{files} files done, last: {key}")
    print(f"{files} files")

if __name__ == "__main__":
    main()


