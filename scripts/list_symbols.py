import boto3
import json
import os
from pathlib import Path
 
aws_lambda = boto3.client("lambda", region_name="ap-southeast-1")
s3 = boto3.client("s3", region_name="ap-southeast-1")
paginator = s3.get_paginator("list_objects_v2")

lambda_function = "binance-futures-collector"

def get_variables(lambda_function):
    """
    Return S3 bucket, S3 prefix and period from the collector Lambda's environment variables.
    Symbols come from S3, not from the Lambda.
    """
    config = aws_lambda.get_function_configuration(FunctionName=lambda_function)
    s3_bucket = config["Environment"]["Variables"]["S3_BUCKET"]
    s3_prefix = config["Environment"]["Variables"]["S3_PREFIX"]
    period = config["Environment"]["Variables"]["PERIOD"]
    return s3_bucket, s3_prefix, period


bucket, prefix, _ = get_variables(lambda_function)

pages = paginator.paginate(Bucket=bucket, Prefix=prefix + "/endpoint=klines/" , Delimiter="/")

symbols = []

for page in pages:
    for folder in page.get("CommonPrefixes", []):
        # folder["Prefix"] looks like: "binance-futures/endpoint=klines/symbol=0GUSDT/"
        folder_name = folder["Prefix"].split("/")[-2]  # "symbol=0GUSDT"
        
        if folder_name.startswith("symbol="):
            symbol = folder_name.strip().split("=")[-1]  # "0GUSDT"
            symbols.append(symbol)

if not symbols:
    raise ValueError("No symbols found in S3 bucket.")

payload = {"symbols": sorted(symbols), "count": len(symbols)}

output_folder = Path(__file__).resolve().parent.parent / "infra"
file_path = os.path.join(output_folder, "symbols.json")

os.makedirs(output_folder, exist_ok=True)

with open(file_path, "w", encoding="utf-8") as f:
    json.dump(
        payload,
        f,
        indent=2,
        ensure_ascii=False,  # Keeps Chinese characters readable
    )

print(f"Symbols written to {file_path}. Total symbols: {len(symbols)}")