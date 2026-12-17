select
  NULLIF(sumopeninterest, 0) as sumopeninterest,
  NULLIF(sumopeninterestvalue, 0) as sumopeninterestvalue,
  cmccirculatingsupply,
  "timestamp",
  symbol,
  year

from {{ source('binance_futures', 'open_interest') }} 