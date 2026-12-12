select
    daily_price_id,
    price_date,
    ticker,
    close_price_usd
from {{ ref('fct_daily_prices') }}
where close_price_usd <= 0
