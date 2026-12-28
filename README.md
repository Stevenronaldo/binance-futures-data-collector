# 📊 Binance Futures Data Pipeline

An end-to-end data pipeline that collects **klines, funding rate, and derivatives** data from the Binance USDⓈ-M Futures API, stores it as Hive-partitioned Parquet in S3, and exposes it through an Athena serving layer, with a **dbt** project building a single **features matrix** designed for time-series analysis and ML model development.

All infrastructure is defined in **Terraform**, every dataset is validated against an explicit schema before it is written, and every run is checked for data gaps and staleness. Quality issues are logged to CloudWatch; failures alert by email through SNS.

---

## Overview

Once a day, an EventBridge schedule starts a **dispatcher** Lambda. It lists the USDT perpetual futures from Binance's `exchangeInfo` and sends one SQS message per symbol. A **collector** Lambda handles one symbol per invocation and collects **7 datasets** for it from the Binance Futures API. Raw data lands in S3 as Parquet, partitioned by endpoint, symbol, and year, and is queried through Glue/Athena external tables. A dbt project turns those tables into a single hourly feature matrix.

The pipeline has five layers:

1. **Ingestion** — EventBridge → dispatcher Lambda → SQS queue → collector Lambda (one symbol per invocation, up to 10 in parallel). Transient HTTP errors are retried inside the run; a symbol that fails is retried by SQS and, after 3 attempts, moved to a dead-letter queue.
2. **Storage** — Hive-partitioned Parquet in S3 (`endpoint=` / `symbol=` / `year=`), loaded incrementally via watermarks and enforced against a per-endpoint schema.
3. **Serving** — Glue Data Catalog external tables (partition projection) in Athena.
4. **Transformation** — a dbt project (`binance_futures_dbt/`) with one staging view per table, a One Big Table feature matrix stored as a table, tests, and a coverage check. It runs daily in its own Lambda, from a container image.
5. **Monitoring** — in-Lambda data quality checks logged to CloudWatch, plus alarms for a symbol that keeps failing, a failed dispatcher, a failed dbt build, and a schedule that stopped, routed to SNS email.

**Symbols.** The dispatcher selects perpetuals quoted in USDT on a single coin (`quoteAsset` USDT, `contractType` PERPETUAL, `underlyingType` COIN; see `fetch_symbols` in [`src/utils.py`](src/utils.py)). The daily run sends the live ones (status `TRADING`, about 520 in December 2026). Delisted symbols (status `SETTLING`, about 135) are collected once by invoking the dispatcher with `{"statuses": ["SETTLING"]}`; for them the collector skips the derivatives endpoints, and their derivatives history comes from the archive (see [Scripts](#scripts)).

Incremental loading is driven by a **per-symbol, per-endpoint watermark** stored as a small JSON file in S3. On the first run, each endpoint backfills its full available history; on every subsequent run, fetching resumes from the last recorded `startTime`, and new rows are upserted — deduplicating by the endpoint's time field so no rows are ever duplicated.

**Collected datasets per symbol:**

| Dataset | Binance Endpoint | Time Field | First-Run Backfill |
| :---- | :---- | :---- | :---- |
| Klines (OHLCV) | `/fapi/v1/klines` | `open_time` | From 2019-09-05 (futures launch) |
| Index Price Klines | `/fapi/v1/indexPriceKlines` | `open_time` | From 2019-09-05 (futures launch) |
| Funding Rate | `/fapi/v1/fundingRate` | `fundingTime` | From 2019-09-05 (futures launch) |
| Open Interest | `/futures/data/openInterestHist` | `timestamp` | Last ~30 days (API limit)\* |
| Global Long/Short Account Ratio | `/futures/data/globalLongShortAccountRatio` | `timestamp` | Last ~30 days (API limit)\* |
| Top Trader Account Ratio | `/futures/data/topLongShortAccountRatio` | `timestamp` | Last ~30 days (API limit)\* |
| Top Trader Position Ratio | `/futures/data/topLongShortPositionRatio` | `timestamp` | Last ~30 days (API limit)\* |

\* Older derivatives history can be filled once from the Binance public data archive with [`scripts/backfill_derivatives.py`](#scripts).

**Note on backfill limits:** Binance's `/futures/data/*` endpoints only expose the most recent ~30 days of history and reject older times with HTTP 400 (`-1130`), so derivatives first-runs backfill the ~30-day window available. Klines, index price klines, and funding rate have no such limit and are paginated all the way back to the futures launch (or the symbol's listing date, if later).

**Note on derived features:** the taker buy/sell ratio and the basis are *not* collected from their dedicated endpoints — both are derived at query time from data already collected (klines `taker_buy_base` / `volume`, and klines vs. index price klines), avoiding redundant datasets.

---

## Architecture

```mermaid
flowchart TD
    EB["EventBridge<br/>daily 00:05 UTC"] --> DSP["Dispatcher Lambda<br/>exchangeInfo → USDT perpetuals"]
    DSP --> Q[["SQS queue<br/>one message per symbol"]]
    Q --> L["Collector Lambda<br/>one symbol per invocation<br/>up to 10 in parallel"]
    Q -. after 3 failed attempts .-> DLQ[["Dead-letter queue"]]

    L --> K[klines]
    L --> IP[index price klines]
    L --> F[funding rate]
    L --> D[4 derivatives endpoints]

    K --> S3[("Amazon S3<br/>Parquet: endpoint / symbol / year")]
    IP --> S3
    F --> S3
    D --> S3

    S3 --> G["Glue Data Catalog<br/>7 external tables<br/>partition projection"]
    G --> DBT["dbt (Athena)<br/>7 staging views → features_matrix table"]
    EB2["EventBridge<br/>daily 00:20 UTC"] --> DL["dbt Lambda<br/>container image from ECR"]
    DL -- dbt build --> DBT

    L -- quality issues --> CWL[CloudWatch Logs]
    DLQ --> A1["CloudWatch alarm<br/>DLQ not empty"] --> SNS[SNS topic → email]
    DSP -. on failure .-> SNS
    CW["CloudWatch alarm<br/>no collector or dbt invocations in 24h"] --> SNS
    DL -. on error .-> A2["CloudWatch alarm<br/>dbt failed"] --> SNS
```

**Per endpoint, per symbol, each run:**

1. Read the watermark JSON (`last_startTime`). Missing file → treated as first run.
2. **First run:** klines / index price / funding rate paginate from 2019-09-05; derivatives fetch the last ~30 days.
3. **Incremental run:** fetch from `last_startTime` minus `LOOKBACK_WINDOW` (default 2 days), so rows Binance publishes late are picked up on the next run; the upsert in step 7 deduplicates the overlap. For derivatives, a start older than Binance's ~30-day retention is clamped forward to the oldest available time (the lost range is reported as a gap in step 6).
4. Report any columns Binance returned that are not in the endpoint's schema.
5. **Enforce the schema** (`clean_df`): cast every column to its declared type, turn empty strings into null for nullable columns, fail on missing columns, unparseable values, or nulls in non-nullable columns, keep only the schema's columns, and deduplicate on the time field.
6. Run gap and freshness checks (see [Monitoring](#monitoring--data-quality)).
7. Upsert into the endpoint's yearly Parquet file(s) (read → concat → drop duplicates → sort → write).
8. Write the new watermark.

After all endpoints have run, quality issues are printed to CloudWatch Logs, one line each. If any endpoint failed, the invocation raises instead, with every error line (and that attempt's quality issues) in the exception message. SQS then retries the symbol: up to 3 attempts, about an hour apart, before the message moves to the dead-letter queue.

**Long backfills:** if an invocation gets close to the Lambda timeout, it stops before the next endpoint and raises. Watermarks of the finished endpoints are already saved, so the SQS retry resumes where it left off.

One file is written **per endpoint, per symbol, per year**. The datasets are joined into a single wide table only in the dbt layer (see below), not at ingestion.

### Pagination

| Endpoints | Paging | Stops when |
| :---- | :---- | :---- |
| Klines, index price klines, funding rate | by `startTime`; next page starts after the last row received | a page returns fewer rows than the limit |
| Derivatives (`/futures/data/*`) | fixed time windows using `endTime` only; next window starts at the previous `endTime + 1` | the window reaches the current time |

The derivatives endpoints ignore `startTime` on its own (they return the newest rows) and answer "latest N rows ≤ `endTime`", so they are paged by time window rather than by the rows returned. Advancing by window, not by the last row, guarantees the loop always moves forward, even on empty or short pages. The last window's row limit is rounded **up** so its oldest row is never cut off.

---

## Environment Variables

These are set on the Lambdas by Terraform:

| Variable | Lambda | Required | Default | Description |
| :---- | :---- | :---- | :---- | :---- |
| `S3_BUCKET` | collector | ✅ | — | S3 bucket name where Parquet and watermark files are stored |
| `S3_PREFIX` | collector | ❌ | `binance-futures` | Key prefix for all data and watermark files |
| `PERIOD` | collector | ❌ | `1h` | Aggregation period for klines & derivatives (`5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `6h`, `12h`, `1d`) |
| `LOOKBACK_WINDOW` | collector | ❌ | `2d` | How far before the watermark each run starts fetching, to pick up rows Binance publishes late (Terraform allows `12h`, `1d`, `2d`, `3d`, `7d`) |
| `QUEUE_URL` | dispatcher | ✅ | — | SQS queue the symbol messages are sent to |

Symbols are not configured: the dispatcher reads them from Binance on every run, and each SQS message carries one symbol and its status.

Incremental fetching is bounded by the watermark, not a fixed row count. Funding rate ignores `PERIOD` (it has fixed settlement times).

---

## S3 Output

### Layout

```
s3://{S3_BUCKET}/{S3_PREFIX}/
├── _watermark/
│     └── {SYMBOL}-{endpoint}-period={PERIOD}.json
└── endpoint={endpoint}/
      └── symbol={SYMBOL}/
            └── year={YYYY}/
                  └── data.parquet
```

Hive-style partition keys (`endpoint=`, `symbol=`, `year=`) let Athena use **partition projection** to prune down to only the symbols and years a query touches.

**Why yearly partitions?** The data is small per symbol (about 2 GB in total for ~650 symbols in December 2026). Monthly partitions would have produced thousands of ~6 KB files — the classic small-files problem, where per-file overhead dominates query time. Yearly partitions keep files a reasonable size while still letting time-bounded queries skip old years.

**Old versions.** The bucket has versioning enabled, and the collector rewrites each live symbol's current-year files every day. A lifecycle rule on the prefix ([`infra/s3.tf`](infra/s3.tf)) deletes replaced versions after 30 days, so a bad write can still be undone for a month. The lifecycle resource replaces the bucket's whole lifecycle configuration, so any other rule for the bucket must go in the same file.

### Watermark file

Each `_watermark/*.json` tracks incremental state for one symbol + endpoint:

```json
{
  "symbol": "BTCUSDT",
  "period": "1h",
  "endpoint": "openInterestHist",
  "last_startTime": 1718000000000,
  "update_time": 1718003600000,
  "update_time_UTC": "2024-06-10T08:00:00+00:00"
}
```

Funding rate has no period, so its watermark is `{SYMBOL}-fundingRate-period=None.json`.

### Parquet schemas

Every endpoint's columns, types, and nullability are declared in [`src/endpoints.py`](src/endpoints.py) and enforced before anything is written, so each file always has exactly these columns, in this order:

| Endpoint | Columns |
| :---- | :---- |
| `klines` | `open_time` · `open` · `high` · `low` · `close` · `volume` · `close_time` · `quote_volume` · `num_trades` · `taker_buy_base` · `taker_buy_quote` |
| `indexPriceKlines` | `open_time` · `open` · `high` · `low` · `close` · `close_time` |
| `fundingRate` | `symbol` · `fundingTime` · `fundingRate` · `markPrice`† · `rateType`† |
| `openInterestHist` | `symbol` · `sumOpenInterest` · `sumOpenInterestValue` · `CMCCirculatingSupply`† · `timestamp` |
| `globalLongShortAccountRatio`, `topLongShortAccountRatio`, `topLongShortPositionRatio` | `symbol` · `longAccount` · `longShortRatio` · `shortAccount` · `timestamp` |

† nullable. `markPrice` is empty for old funding records (e.g. 2019), and `rateType` was added by Binance in 2026.

- Time fields are `int64`, prices/ratios `float64`, `symbol` and `rateType` strings.
- For `topLongShortPositionRatio`, `longAccount` and `shortAccount` represent position share rather than account share.
- Derivatives rows filled from the archive (see [Scripts](#scripts)) only carry `symbol`, `timestamp`, and the ratio / open interest columns; the remaining columns are null for those rows, and some archive ratios are empty.
- All timestamp/time fields are Unix epoch **milliseconds (UTC)**, stored exactly as Binance returns them (tz-naive Parquet for Athena compatibility).

---

## Serving Layer (Athena)

The raw Parquet files are exposed as a queryable serving layer in the `binance_futures` Glue database. These tables are the sources for the dbt layer.

### External Tables

Seven external tables (one per endpoint) sit over the S3 data, each using **partition projection** on two keys — partitions are computed at query time with zero maintenance (no crawlers, no `MSCK REPAIR`, no manual `ADD PARTITION`):

- `symbol` — `enum` projection. The values come from [`infra/symbols.json`](infra/symbols.json), which [`scripts/list_symbols.py`](scripts/list_symbols.py) writes from the `symbol=` folders under `endpoint=klines/` in S3. A symbol missing from that list is invisible to Athena even when its files exist (see [Adding symbols](#adding-symbols)). Non-ASCII symbols such as `币安人生USDT` work.
- `year` — `int` column with `date` projection, format `yyyy`, range `2019,NOW`, so new years appear automatically. Filter it as a number: `WHERE year = 2025` (no quotes).

Partition pruning has been verified: for BTCUSDT klines, `WHERE year = 2025` scans 14% of the data, exactly that year's share of the rows.

The tables are defined only in [`infra/athena.tf`](infra/athena.tf). To see the SQL of a deployed table, run in Athena:

```sql
SHOW CREATE TABLE binance_futures.funding_rate;
```

Equivalent DDL, for reference (funding rate):

```sql
CREATE EXTERNAL TABLE funding_rate (
    fundingtime BIGINT,
    fundingrate DOUBLE,
    markprice   DOUBLE,
    ratetype    STRING
)
PARTITIONED BY (symbol STRING, year INT)
STORED AS PARQUET
LOCATION 's3://<your-bucket>/binance-futures/endpoint=fundingRate'
TBLPROPERTIES (
    'projection.enabled'       = 'true',
    'projection.symbol.type'   = 'enum',
    'projection.symbol.values' = 'BTCUSDT,ETHUSDT,...',
    'projection.year.type'     = 'date',
    'projection.year.format'   = 'yyyy',
    'projection.year.range'    = '2019,NOW'
);
```

---

## Transformation Layer (dbt)

The feature matrix is built by the dbt project in [`binance_futures_dbt/`](binance_futures_dbt/), using the `dbt-athena` adapter. dbt only reads the Terraform-managed tables in `binance_futures`; everything it builds goes into its own Glue database, **`binance_futures_dbt`**, so the two never overlap.

| Layer | Models | Materialization |
| :---- | :---- | :---- |
| Sources | the 7 external tables in `binance_futures` ([`models/_sources_binance_futures.yml`](binance_futures_dbt/models/_sources_binance_futures.yml)) | — (owned by Terraform) |
| Staging | `stg_binance_futures__<table>`: one per source, light cleanup only (klines also drops candles after a delisting, see below) | view |
| Mart | `features_matrix`: the One Big Table | table |

### Feature Matrix (One Big Table)

`features_matrix` is a denormalized **One Big Table (OBT)**: a single hourly feature matrix per `(symbol, ts)` built by joining all endpoints, designed as the training dataset for downstream ML.

Transformations:

- **Timestamp alignment** (in `stg_binance_futures__funding_rate`) — funding-rate timestamps drift a few milliseconds off the hour, in either direction. Timestamps are stored raw and snapped to the hour on read with `((fundingtime + 3600000 / 5) / 3600000) * 3600000`: adding 12 minutes before the integer-division floor means a timestamp slightly *before* the hour (e.g. `07:59:59.998`) lands on `08:00` rather than falling back to `07:00`, so joins match cleanly. The staging model keeps the name `fundingtime` for the rounded value. The Lambda quality check applies the same rounding rule, so both agree on what "on the hour" means.
- **Funding-rate forward-fill** — funding settles every 8 h while other metrics are hourly. A `LAST_VALUE(...) IGNORE NULLS OVER (PARTITION BY symbol ORDER BY ts)` window carries the last known funding rate forward across the intervening hours. The frame is backward-looking only (`UNBOUNDED PRECEDING` to `CURRENT ROW`), so there is no look-ahead leakage. Hours before a symbol's first settlement have a null funding rate.
- **Derived features** — `basis_rate` computed as `(close − index_close) / index_close`; taker long/short ratio derived inline from klines as `taker_buy_base / (volume − taker_buy_base)`. Values are not rounded.
- **Redundancy pruning** — base-vs-quote duplicate columns (`sumOpenInterestValue`, `quote_volume`) and near-static fields (`CMCCirculatingSupply`) are dropped in favour of a single representative per concept.
- **Delisted symbols** (in `stg_binance_futures__klines`) — after a delisting, Binance keeps returning candles with zero volume and a frozen price; `FTMUSDT` last traded on 2025-01-06 but had candles until December 2026. The staging model keeps only rows with `volume > 0`, so a dead symbol is not ranked as a live one. Raw data in S3 is unchanged. In a 33-symbol sample, only 4 zero-volume hours (all in 2019) fell between real trades.

Every other table is **LEFT-joined** onto klines, so the matrix keeps the full kline history since 2019 (or the symbol's listing), and rows from other tables after a symbol's last trade drop out too. Hours with no derivatives or index row have nulls in those columns instead of being dropped, so gaps stay visible. Archive-backfilled hours can also have null long/short ratios. Filter explicitly when building features, for example `WHERE sumopeninterest IS NOT NULL`.

`features_matrix` is stored as a table, not a view. As a view, every query repeated the seven-table join over about 38,000 possible `symbol`/`year` partitions (687 symbols × 8 years × 7 tables), and S3 throttled the dbt tests that ran at the same time (`HIVE_S3_THROTTLING`). As a table, the join runs once per build and queries read the stored result.

Two consequences:

- **It is only as fresh as the last `dbt build`.** The [dbt Lambda](#daily-run-in-lambda) rebuilds it every day at 00:20 UTC. Rebuild it by hand if you need newer data or have just run a backfill.
- **A rebuild drops the old table before creating the new one**, so if the build fails, the table is missing until the next successful run. If S3 throttles the build, run `dbt build --select features_matrix --threads 1`.

### Tests

Two kinds of tests, defined in [`models/staging/_stg_binance_futures__models.yml`](binance_futures_dbt/models/staging/_stg_binance_futures__models.yml) and [`models/marts/_marts_models.yml`](binance_futures_dbt/models/marts/_marts_models.yml):

**Data tests** (24) check the real data in Athena:

- Every staging model and `features_matrix` is unique on its key (`symbol` + `open_time`, `"timestamp"`, the rounded `fundingtime`, or `ts`), using `dbt_utils.unique_combination_of_columns`. A duplicate in any input would silently duplicate rows in the matrix, so these tests fail loudly instead of deduplicating in SQL.
- The key columns are `not_null`: a single row with a null key passes a uniqueness test, but never matches a join.

**Unit tests** (2) check the SQL logic on fake rows with known answers, so they read no data:

- `features_matrix_joins_fill_and_ratios`: the LEFT JOIN keeps an hour with missing open interest, funding is forward-filled without look-ahead, zero volume gives a null taker ratio, and a symbol with no settlements has a null funding rate.
- `funding_rate_rounds_to_hour`: the funding-time rounding, including both edges of the rule (12 minutes before and 48 minutes after the hour). It must match `round_ms` in `src/lambda_collector.py`.

The data tests only check that rows are well-formed; a logic bug such as a forward-fill ordered the wrong way produces plausible values and passes them. Both unit tests were confirmed to fail on that kind of bug.

Model and column descriptions live in the same YAML files; `dbt docs generate && dbt docs serve` shows them with the lineage graph.

### Coverage check

The data tests check only the rows that exist, so a symbol with half its history missing still passes them. [`analyses/coverage.sql`](binance_futures_dbt/analyses/coverage.sql) returns one row per symbol: first and last hour, row count and missing hours for klines and open interest, and an `issue` column that flags open interest that is missing, starts late, or ends early. Open interest stands in for the four derivatives tables, which the archive backfill fills from the same files.

dbt compiles files in `analyses/` but never builds them. Run it by hand after a backfill, from `binance_futures_dbt/`:

```bash
dbt show --select coverage --limit 1000
```

or paste the SQL from `dbt compile --select coverage` (in `target/compiled/`) into Athena. Symbols with an `issue` can be backfilled again with `--symbols` (see [Scripts](#scripts)).

### Running dbt

1. Install the pinned versions: `pip install -r binance_futures_dbt/requirements.txt` (`dbt-core` 1.12.6, `dbt-athena` 1.11.1). They are kept out of the root `requirements.txt`, which lists the Lambda's dependencies only. Pin `dbt-core` explicitly: `dbt-athena` allows pre-releases, so an unpinned install can pick up a dbt beta.
2. Create `binance_futures_dbt/.env` (gitignored):
   ```
   DBT_S3_BUCKET=<your-bucket>
   DBT_REGION=ap-southeast-1
   DBT_AWS_PROFILE=dbt
   ```
   `profiles.yml` reads all three with `env_var()`. dbt 1.12.6 loads `.env` from the project folder automatically when run from there; if your dbt version doesn't, export the variables first (`set -a; source .env; set +a`). `DBT_AWS_PROFILE` has no default on purpose: if it is missing, dbt fails instead of silently running with your admin credentials.
3. Credentials: dbt runs as its own least-privilege IAM user, `binance-futures-dbt` (see [IAM Permissions](#iam-permissions)). Terraform creates the user but not its access key, which would otherwise be stored in plain text in `terraform.tfstate`. Create the key once with an admin profile and store it as the `dbt` AWS CLI profile:
   ```bash
   aws iam create-access-key --user-name binance-futures-dbt
   aws configure --profile dbt          # paste the key; region ap-southeast-1
   aws sts get-caller-identity --profile dbt   # should show user/binance-futures-dbt
   ```
4. From `binance_futures_dbt/`:
   ```bash
   dbt deps     # installs dbt_utils
   dbt debug    # checks the profile and the Athena connection
   dbt build    # builds the views and the table, and runs all tests in dependency order (24 data + 2 unit)
   ```
   `dbt build` runs each model's unit tests before building it and its data tests right after, and skips downstream models when a test fails. `dbt run` and `dbt test` do the two halves separately.

Query results go to `s3://<bucket>/athena_result/`. The data of `features_matrix`, the only model stored as a table, goes to `s3://<bucket>/dbt/`.

### Daily run in Lambda

The `binance-futures-dbt` Lambda runs `dbt build` every day at 00:20 UTC, 15 minutes after the collector starts. [`dbt_handler.py`](binance_futures_dbt/dbt_handler.py) runs dbt once, prints a JSON summary (counts, failed and warned nodes, the five slowest nodes), and raises if anything failed.

- **The gap is a fixed time, not a dependency.** The collector normally finishes within a few minutes. A symbol that fails is only retried by SQS after an hour, so its new rows reach `features_matrix` on the next day's run.
- **Container image, not a zip.** dbt and its dependencies are too large for a Lambda zip (250 MB unzipped, layers included). The [`Dockerfile`](binance_futures_dbt/Dockerfile) installs the pinned requirements before copying the project, so a change to a model does not reinstall dbt.
- **Only `/tmp` is writable in Lambda,** so the image points dbt's target and log folders there.
- **The locks are replaced before dbt is imported.** dbt creates `multiprocessing` locks, which need `/dev/shm`, and Lambda does not have it. dbt only uses threads, so the handler swaps in `threading` locks. The order matters: dbt creates one of the locks while it is being imported.
- **Credentials** come from the Lambda's role, through the `ci` target in [`profiles.yml`](binance_futures_dbt/profiles.yml). The local `dev` target uses the `dbt` AWS CLI profile.
- **Failures:** Lambda retries a failed run up to twice, and the `binance-futures-dbt-failed` alarm sends an email.

**Releasing a change.** The image contains the models, so a change to SQL or to the handler needs a new image. Tags are the git commit and cannot be overwritten, so commit first. From `binance_futures_dbt/`:

```bash
TAG=$(git rev-parse --short HEAD)
docker build --platform linux/amd64 --provenance=false -t binance-futures-dbt:$TAG .

# Test it without /dev/shm, like Lambda. Expect "status": "ok" in the summary.
docker run --rm --ipc=none -e DBT_REGION=ap-southeast-1 -e DBT_S3_BUCKET=dummy \
  --entrypoint python binance-futures-dbt:$TAG -c "
import dbt_handler as h
h.DBT_ARGS = ['compile', '--target', 'ci', '--project-dir', '/var/task', '--no-populate-cache', '--no-introspect']
h.handler({}, None)"

REPO=$(terraform -chdir=../infra output -raw ecr_repository_url)
aws ecr get-login-password --region ap-southeast-1 | docker login --username AWS --password-stdin ${REPO%%/*}
docker tag binance-futures-dbt:$TAG $REPO:$TAG
docker push $REPO:$TAG
```

Then set `dbt_image_tag` in [`infra/variables.tf`](infra/variables.tf) to the new tag and run `terraform apply`. To go back to an older version, set the old tag and apply again.

To run it by hand:

```bash
aws lambda invoke --function-name binance-futures-dbt --invocation-type Event --region ap-southeast-1 /dev/stdout
aws logs tail /aws/lambda/binance-futures-dbt --follow --region ap-southeast-1
```

`Event` returns immediately. A synchronous call times out in the CLI after 60 seconds, and the CLI may then start the function again.

---

## Monitoring & Data Quality

Each way the pipeline can go wrong has its own signal:

| Failure mode | Detection | Where it goes |
| :---- | :---- | :---- |
| Data arrives but has holes or is stale | In-Lambda gap / freshness checks | CloudWatch Logs, one line per issue |
| A symbol keeps failing (API error, schema violation, timeout) | The invocation raises → SQS retries it (3 attempts) → dead-letter queue | CloudWatch alarm `binance-futures-symbols-dlq-not-empty` → SNS email |
| The dispatcher fails | 2 async retries, then the Lambda `OnFailure` destination | SNS email |
| dbt fails (model error, failed test, timeout) | The handler raises → CloudWatch alarm `binance-futures-dbt-failed`: `Errors > 0` in 1 h, missing data treated as not breaching | SNS email |
| Nothing runs (schedule broken/disabled) | CloudWatch alarms `binance-futures-collector-not-running` and `binance-futures-dbt-not-running`: `Invocations < 1` over 24 h, missing data treated as breaching | SNS email |

**Why the not-running alarm?** A failure destination only fires when the function actually runs and fails. If the schedule stops triggering, nothing fails — the pipeline just goes silent — so "no runs" needs its own alarm.

**Why missing data is treated differently.** Lambda publishes no metrics when a function does not run. For `Invocations` that silence is the problem, so it counts as breaching. For `Errors` it is normal, because dbt runs once a day: if it counted as breaching, the alarm would stay on all day and a real failure would not change its state or send an email. An `OK` email from `binance-futures-dbt-failed` means "no new errors", not that dbt was fixed.

**Why quality issues are not emailed.** They used to be, one email per symbol, and a gap email arrived every day for a different symbol. Most appear to be hours Binance publishes late, which the next run's `LOOKBACK_WINDOW` re-fetch fills: in a 58-symbol sample covering December 2025 to December 2026, only 1-2 one-hour gaps per derivatives table remained in the stored data. An alert that fires every day stops being read, so quality issues are logged, and permanent gaps are found with the [coverage check](#coverage-check). To count them in CloudWatch Logs Insights (log group `/aws/lambda/binance-futures-collector`):

```
filter @message like /Quality:/ | stats count() by bin(1d)
```

**Quality check details:**

- **Gap check** — looks for missing intervals, starting from the previous watermark so the boundary between runs is checked too.
- **Freshness check** — flags an endpoint whose latest row is older than expected; on a day with no new data, the previous watermark is checked instead. Only for `TRADING` symbols: a delisted symbol is expected to stop.
- **Funding rate** — only gaps longer than 8 h are flagged, because Binance can change a symbol's settlement interval.
- **Extra columns** — columns Binance adds that are not in the schema are reported and dropped, so new API fields never change the stored files.
- **Schema violations** — a missing column, an unparseable value, or a null in a non-nullable column fails that endpoint (an error, not a quality issue). The other endpoints still run, then the invocation raises so SQS retries the symbol; the failed endpoint's watermark does not move.

**Tip:** confirm the SNS email subscription with `--authenticate-on-unsubscribe true` so a stray click on an email's unsubscribe link can't silently remove it.

---

## Infrastructure (Terraform)

All AWS resources live in `infra/`, one file per concern. They were originally created by hand and brought under Terraform with `import` blocks, then renamed for consistency.

| Resource | Name |
| :---- | :---- |
| Lambda functions | `binance-futures-dispatcher`, `binance-futures-collector`, `binance-futures-dbt` |
| IAM roles | `binance-futures-dispatcher-role`, `binance-futures-collector-role`, `binance-futures-dbt-role` |
| EventBridge rules | `binance-futures-dispatcher-daily`, `binance-futures-dbt-daily` |
| ECR repository | `binance-futures-dbt`: immutable tags, scan on push, keeps the last 10 images (`infra/ecr.tf`) |
| SQS queues | `binance-futures-symbols` + dead-letter queue `binance-futures-symbols-dlq` |
| CloudWatch log groups | `/aws/lambda/binance-futures-dispatcher`, `/aws/lambda/binance-futures-collector`, `/aws/lambda/binance-futures-dbt` (30-day retention) |
| CloudWatch alarms | `binance-futures-collector-not-running`, `binance-futures-symbols-dlq-not-empty`, `binance-futures-dbt-failed`, `binance-futures-dbt-not-running` |
| SNS topic | `lambda-error-notification` |
| Glue database | `binance_futures` (+ 7 external tables) |
| S3 bucket | `var.s3_bucket`: versioning, public access blocked, lifecycle rules `expire-old-versions-<prefix>` (replaced versions, 30 days) and `expire-athena-results` (query results, 30 days); protected with `prevent_destroy` (`infra/s3.tf`) |
| IAM user (local dbt) | `binance-futures-dbt` (`infra/dbt_iam.tf`) |
| Shared IAM policies | `binance-futures-lambda-logs` (all three Lambda roles), `binance-futures-dbt-access` (dbt user and dbt role) (`infra/iam.tf`) |
| EC2 instance (optional) | `binance-futures-backfill`, only while `backfill_instance = true` (`infra/backfill_ec2.tf`) |

The `binance_futures_dbt` Glue database is not in Terraform: dbt creates and replaces its views and table on every run.

**Setup:**

```bash
cd infra
cp terraform.tfvars.example terraform.tfvars   # fill in bucket name and notification email
terraform init
terraform plan
terraform apply
```

`terraform.tfvars` is gitignored so the bucket name and email address stay out of the repo. The Athena symbol list, [`infra/symbols.json`](infra/symbols.json), is tracked: it holds only public symbol names, and Terraform fails without it.

The deployment zip is built by Terraform from `src/lambda_collector.py`, `src/lambda_dispatcher.py`, `src/endpoints.py`, and `src/utils.py` (`infra/data.tf`). A new file in `src/` must be added there too, or the Lambda fails on import.

---

## IAM Permissions

Each Lambda has its own execution role (managed by Terraform, [`infra/iam.tf`](infra/iam.tf)), with only what it needs:

| Role | Permissions |
| :---- | :---- |
| `binance-futures-collector-role` | `binance-futures-lambda-logs`; S3 read/write on the data prefix and list on the bucket; receive, delete and read attributes on the symbols queue (needed by the SQS trigger) |
| `binance-futures-dispatcher-role` | `binance-futures-lambda-logs`; `sqs:SendMessage` on the symbols queue (also covers batches); `sns:Publish` on the error topic, because the `OnFailure` destination publishes with the function's own role |
| `binance-futures-dbt-role` | `binance-futures-lambda-logs`; `binance-futures-dbt-access` (see [dbt access](#dbt-access)) |

`binance-futures-lambda-logs` replaces the AWS managed `AWSLambdaBasicExecutionRole`, which allows writing to every log group in the account. This one allows only the three log groups of this pipeline.

The collector's own policies:

```json
[
  {
    "Effect": "Allow",
    "Action": ["s3:GetObject", "s3:PutObject"],
    "Resource": "arn:aws:s3:::your-bucket-name/binance-futures/*"
  },
  {
    "Effect": "Allow",
    "Action": "s3:ListBucket",
    "Resource": "arn:aws:s3:::your-bucket-name"
  },
  {
    "Effect": "Allow",
    "Action": ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"],
    "Resource": "arn:aws:sqs:<region>:<account-id>:binance-futures-symbols"
  }
]
```

`s3:ListBucket` matters: without it, S3 returns `AccessDenied` instead of `NoSuchKey` for a missing watermark, and first-run detection would fail.

### dbt access

dbt never runs as an admin. It runs as the IAM user `binance-futures-dbt` on a local machine and as the role `binance-futures-dbt-role` in Lambda. Both use the same managed least-privilege policy, `binance-futures-dbt-access` ([`infra/iam.tf`](infra/iam.tf)). Raw data is read-only for it; it can only write to its own Glue database and S3 prefixes:

| Statement | Actions | Resources |
| :---- | :---- | :---- |
| `RunAthenaQueries` | start, poll, read and stop queries; read the workgroup | workgroup `primary` |
| `ReadGlueCatalog` | get databases, tables and partitions | catalog, `binance_futures` and `binance_futures_dbt` |
| `ManageDbtTables` | create, update and delete tables; list table versions | catalog, `binance_futures_dbt` only |
| `ReadRawData` | `s3:GetObject` | `<bucket>/binance-futures/*` |
| `WriteDbtAndQueryResults` | get, put and delete objects | `<bucket>/athena_result/*`, `<bucket>/dbt/*` |
| `ListBucket` | `s3:ListBucket`, `s3:GetBucketLocation` | the bucket |

Things that are easy to get wrong:

- **Glue checks three resources per table action:** the catalog, the database and the table. The catalog ARN is in `ManageDbtTables` for that reason; writes to raw tables are still denied because their database and table ARNs are not listed.
- **The raw S3 read is needed** even though the tables are in Glue: Glue holds only metadata, and Athena reads the Parquet files with the caller's own permissions.
- **`glue:GetTableVersions`** is called by dbt-athena after replacing a view, to clean up old table versions. It is scoped to `binance_futures_dbt` only.

Checked with `aws iam simulate-principal-policy` (run as an admin, since the dbt user cannot call IAM): Glue create/update/delete on raw tables and S3 writes under `binance-futures/` are denied; the same actions on `binance_futures_dbt` and `dbt/` are allowed. `dbt build` passes as this user and in the Lambda.

The Lambda role uses temporary credentials. The user's access key is long-lived; IAM Identity Center (SSO) or an assumed role with temporary credentials would be the next step.

---

## Dependencies

Minimum versions ([`requirements.txt`](requirements.txt)):

| Package | Minimum | Why |
| :---- | :---- | :---- |
| `requests` | 2.31 | CVE-2023-32681 fix (proxy credentials leak on redirect) |
| `urllib3` | 1.26 | `Retry(allowed_methods=...)`, used for the Binance HTTP retries |
| `pandas` | 2.1 | `Series.replace("", None)` sets null (older pandas forward-fills instead); oldest version tested |
| `pyarrow` | 10.0.1 | Parquet engine; oldest version pandas 2.2 supports |
| `boto3` | 1.26 | no feature-specific floor; conservative baseline |

No dependencies are bundled in the deployment package — they come from Lambda layers:

| Package | Source |
| :---- | :---- |
| `requests`, `urllib3` | Klayers layer (`Klayers-p314-requests`) |
| `pandas`, `pyarrow` | AWS-managed layer (`AWSSDKPandas-Python314`) |
| `boto3` | Pre-installed in the Lambda runtime |

Because the layers carry the heavy libraries, the dispatcher and collector package is only a few KB, so they do not need a container image. dbt does: see [Daily run in Lambda](#daily-run-in-lambda).

---

## Deployment

### Lambda Settings

| Setting | Dispatcher | Collector |
| :---- | :---- | :---- |
| Handler | `lambda_dispatcher.lambda_handler` | `lambda_collector.lambda_handler` |
| Trigger | EventBridge, daily 00:05 UTC | SQS, batch size 1, maximum concurrency 10 |
| Memory | 256 MB | 512 MB |
| Timeout | 60 s | 600 s |
| Retries | 2 async retries, then `OnFailure` → SNS | 3 attempts; the message stays hidden for 3600 s (6 × the timeout) between them, then moves to the dead-letter queue (kept 14 days) |
| Runtime / architecture | Python 3.14, x86_64 | Python 3.14, x86_64 |

Both functions are built from the same zip. Messages wait at most 1 day in the main queue. The third function, `binance-futures-dbt`, runs a container image with 1024 MB and a 900 s timeout.

**Why parallel workers are safe.** Each upsert reads a Parquet file, merges new rows, and writes it back, so two writers on the same file at once would lose one side's rows. Every file belongs to one symbol and each symbol gets one message per run, so two collector invocations never write the same file; a retry can't overlap the attempt before it, because the message stays hidden for longer than the timeout. The concurrency limit of 10 is there for Binance's request-weight limit (every request logs the used weight as a `[weight]` line). The one exception is `scripts/backfill_derivatives.py`, which writes the same derivatives files and can run across 00:05 UTC. A clash needs both to write the same file within seconds, so it is unlikely: lost collector rows are re-fetched on the next run (`LOOKBACK_WINDOW`), and lost archive rows can be found with the coverage check.

### Schedule

| Setting | Value | Reason |
| :---- | :---- | :---- |
| Collector schedule | `cron(5 0 * * ? *)` — daily 00:05 UTC | ~24 new hourly rows/day; watermark guarantees no gaps regardless of cadence |
| dbt schedule | `cron(20 0 * * ? *)` — daily 00:20 UTC | The collector normally finishes within a few minutes; see [Daily run in Lambda](#daily-run-in-lambda) |
| `PERIOD` | `1h` | 1-hour candles / derivatives aggregation |
| Derivatives history | ~30 days | Binance only exposes recent derivatives data |

Because incremental fetching is watermark-driven, the pipeline self-heals after missed runs for klines, index price klines, and funding rate — it simply fetches everything since the last success. **Derivatives are the exception:** Binance only serves ~30 days of history, so any outage longer than that leaves a permanent gap. After such an outage the collector clamps its start to the oldest available time, resumes on its own, and logs the lost range as a gap. The CloudWatch "not running" alarm exists to catch an outage long before that happens.

### Adding symbols

1. **Collection is automatic.** The dispatcher reads the symbol list from Binance on every run, so a newly listed USDT perpetual is collected from the next 00:05 UTC run. Its first run fetches klines, index price and funding since listing, and the last ~30 days of derivatives.
2. **Make it visible in Athena.** Run `python scripts/list_symbols.py` (rewrites `infra/symbols.json` from S3), then `terraform plan` and `terraform apply` from `infra/`: only the 7 tables' `projection.symbol.values` should change. Until then the data is collected but not queryable. There is no need to do this for each listing; refreshing before the data is next used is enough.
3. **Optionally backfill older derivatives**, for example `python scripts/backfill_derivatives.py --symbols NEWUSDT`. A live symbol needs its first collector run before this.
4. **Delisted symbols** are collected once by invoking the dispatcher with `{"statuses": ["SETTLING"]}`, then backfilled with the script like any other.

The dbt models don't filter on symbols, so once the symbol is visible in Athena, the next dbt run adds it to `features_matrix` without a code change.

---

## Scripts

One-off tools run by hand (not part of the Lambdas). They read the bucket, prefix, and period from the deployed collector Lambda's configuration, so no bucket name is stored in the repo.

- **`scripts/list_symbols.py`** — lists the `symbol=` folders under `endpoint=klines/` in S3 and writes them, sorted, to `infra/symbols.json` for Athena's partition projection. Raises if it finds no symbols, so a wrong prefix can't hide every table behind an empty list.
- **`scripts/backfill_derivatives.py`** — fills derivatives history older than what the API serves, from the Binance public data archive (`data.binance.vision`, daily `metrics` files). Symbols come from `fetch_symbols` (`TRADING` and `SETTLING`), the same universe the dispatcher uses; `--symbols A,B` runs only those. For a live symbol it fills everything before the oldest row already in S3, and skips a live symbol with no S3 files yet (run the collector first). For a delisted symbol, endpoints without files are filled up to its delisting time (`deliveryDate`). Each zip is verified against its `.CHECKSUM` file, only rows on `PERIOD` boundaries are kept, and rows are upserted into the yearly files. It does not touch watermarks, and it prints the failed symbols at the end. The archive only provides open interest and the three long/short ratios, so other columns are null for these rows.

  It needs to reach Binance and can run for days. [`infra/backfill_ec2.tf`](infra/backfill_ec2.tf) creates an optional EC2 instance for it: set `backfill_instance = true` in `terraform.tfvars` (not with `-var`, or a later plain apply deletes it mid-run) and connect with Session Manager; remove the line and apply again to delete it.
- **`scripts/migrate_partitions.py`** — one-off migration from the original single-file-per-symbol layout to the `year=` partitioned layout (writes to `binance-futures-v2/`). Kept for reference; not needed for a new deployment.

---

## Error Handling

- **Unknown status:** a message whose status is not `TRADING` or `SETTLING` raises before anything is fetched, instead of silently collecting less; it ends up in the dead-letter queue.
- **Per-endpoint isolation:** each endpoint runs inside its own `try` in `fetch_process`. If one fails (API error, schema violation), the other endpoints still run; then the invocation raises with every error line, so SQS retries the symbol.
- **Transient HTTP errors:** all Binance calls go through one shared `requests.Session` with a `urllib3` `Retry` policy — up to 3 retries with exponential backoff on 429, 500, 502, 503, 504, timeouts, and connection errors. For 429 the `Retry-After` header is respected.
- **Permanent HTTP errors:** 400 (bad request) and 418 (IP ban) are not retried; retrying a 418 would extend Binance's ban. The error message includes the status code and the start of the response body, so HTML error pages are reported as such.
- **Missing watermark (first run):** `read_watermark` catches `NoSuchKey` → returns `None` → triggers a full backfill for that endpoint.
- **No new data:** the endpoint returns `{"status": "no_new_data"}`; the freshness check still runs against the previous watermark.
- **Stopped early:** with less than 30 s left, the run stops before the next endpoint and raises; the SQS retry continues from the watermarks.
- **Failures:** a collector invocation that raises is retried by SQS (3 attempts), then the message moves to the dead-letter queue and the DLQ alarm emails. A failed dispatcher run is retried twice, then routed to SNS through the `OnFailure` destination.
- **Return body** of a successful collector run includes a per-endpoint summary for its symbol, keyed by Binance endpoint name (a derivatives endpoint skipped for a delisted symbol shows `{"status": "skipped"}`):

```json
{
  "summary": {
    "BTCUSDT": {
      "openInterestHist": {"status": "ok", "new_rows": 24, "total_rows": 720,   "last_startTime": 1718000000000},
      "fundingRate":      {"status": "ok", "new_rows": 3,  "total_rows": 1083,  "last_startTime": 1718000000000},
      "klines":           {"status": "no_new_data"}
    }
  },
  "stopped_early": false
}
```

---

## Project Structure

```
binance-futures-data-collector/
├── src/
│   ├── lambda_dispatcher.py   # Lambda: daily, lists USDT perpetuals, sends one SQS message per symbol
│   ├── lambda_collector.py    # Lambda (SQS worker, one symbol): fetchers, schema enforcement, quality checks, watermarks
│   ├── endpoints.py           # endpoint list + per-endpoint schemas (pure data)
│   └── utils.py               # shared helpers: Binance session + fetch_symbols, period → ms, Parquet upsert to S3
├── scripts/
│   ├── list_symbols.py          # writes infra/symbols.json from the symbol folders in S3
│   ├── backfill_derivatives.py  # one-off: older derivatives history from data.binance.vision
│   └── migrate_partitions.py    # one-off: migration to the year= layout
├── tests/                       # pytest, run from the repo root: dispatcher, collector handler, quality check, utils
├── binance_futures_dbt/
│   ├── dbt_project.yml · profiles.yml · packages.yml
│   ├── requirements.txt                  # pinned dbt-core + dbt-athena
│   ├── Dockerfile · .dockerignore        # container image for the dbt Lambda
│   ├── dbt_handler.py                    # Lambda entry point: runs dbt build, raises on failure
│   ├── analyses/coverage.sql             # per-symbol coverage check, run by hand
│   └── models/
│       ├── _sources_binance_futures.yml  # the 7 Glue tables as dbt sources
│       ├── staging/                      # stg_binance_futures__* views, tests, docs
│       └── marts/                        # features_matrix (One Big Table), tests, docs
├── infra/
│   ├── version.tf · providers.tf · variables.tf · data.tf
│   ├── lambda.tf · iam.tf · events.tf · logs.tf · sns.tf · sqs.tf
│   ├── athena.tf                # Glue database + 7 tables
│   ├── symbols.json             # symbol list for Athena's partition projection
│   ├── s3.tf                    # data bucket: versioning, public access block, lifecycle rule
│   ├── backfill_ec2.tf          # optional EC2 instance for the derivatives backfill
│   ├── dbt_iam.tf               # IAM user for running dbt locally
│   ├── ecr.tf                   # image repository for the dbt Lambda
│   └── terraform.tfvars.example
├── README.md
├── requirements.txt
└── LICENSE
```

---

## Notes

- All timestamps are stored in **UTC** (Unix epoch milliseconds), unmodified; hour alignment happens on read.
- Each endpoint lands in its **own files**. The datasets are joined into a wide feature matrix by the dbt `features_matrix` table when dbt runs, not when the data is collected.
- The upsert logic uses `keep="last"` deduplication, so re-running the function for an overlapping window is safe and idempotent.
- Binance rate limits apply. Fetch loops `time.sleep(0.3)` between pages, and 429 responses are retried only after the `Retry-After` delay (ignoring 429s can trigger a temporary IP ban, HTTP 418).
- `PERIOD` affects klines and derivatives only; funding rate settles on Binance's fixed schedule.
