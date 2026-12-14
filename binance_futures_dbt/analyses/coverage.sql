-- Coverage check: is the history we expect actually there for each symbol?
-- Run by hand after a backfill. dbt compiles this file but never builds it:
--   dbt show --select coverage --limit 1000
--
-- One row per symbol, problems first. issue is null when the symbol looks fine.
-- Open interest stands in for all four derivatives tables, because
-- scripts/backfill_derivatives.py fills them from the same archive files.
-- Missing hours count gaps between the first and last row. They are shown but
-- not flagged, because Binance's own archive has some gaps.

with klines as (
    select
        symbol,
        min(open_time) as first_ms,
        max(open_time) as last_ms,
        count(*) as n_rows
    from {{ ref('stg_binance_futures__klines') }}
    group by symbol
),

open_interest as (
    select
        symbol,
        min("timestamp") as first_ms,
        max("timestamp") as last_ms,
        count(*) as n_rows
    from {{ ref('stg_binance_futures__open_interest') }}
    group by symbol
),

-- Aggregated before this join, so hourly rows cannot multiply each other.
-- Left join: a symbol with no open interest must stay in the result.
joined as (
    select
        k.symbol,
        k.first_ms as kline_first_ms,
        k.last_ms as kline_last_ms,
        k.n_rows as kline_rows,
        -- 3600000 = one hour in ms; + 1 because 01:00 to 03:00 is 3 rows
        (k.last_ms - k.first_ms) / 3600000 + 1 - k.n_rows as kline_missing_hours,
        o.first_ms as oi_first_ms,
        o.last_ms as oi_last_ms,
        o.n_rows as oi_rows,
        (o.last_ms - o.first_ms) / 3600000 + 1 - o.n_rows as oi_missing_hours,
        -- 1638316800000 = 2021-12-01 UTC, where the archive starts for most older symbols
        greatest(k.first_ms, 1638316800000) as oi_expected_first_ms
    from klines k
    left join open_interest o
        on k.symbol = o.symbol
)

select
    symbol,
    case
        -- delisted before the archive starts, so no open interest is expected
        when oi_rows is null and kline_last_ms < 1638316800000 then null
        when oi_rows is null then 'no open interest'
        when oi_first_ms > oi_expected_first_ms + 7 * 86400000 then 'open interest starts late'
        when oi_last_ms < kline_last_ms - 2 * 86400000 then 'open interest ends early'
    end as issue,
    from_unixtime(kline_first_ms / 1000) as first_kline,
    from_unixtime(kline_last_ms / 1000) as last_kline,
    kline_rows,
    kline_missing_hours,
    from_unixtime(oi_first_ms / 1000) as first_oi,
    from_unixtime(oi_last_ms / 1000) as last_oi,
    oi_rows,
    oi_missing_hours
from joined
order by issue nulls last, symbol
