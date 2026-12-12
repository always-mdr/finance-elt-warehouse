with prices as (
    select
        date_day as price_date,
        ticker,
        close_price_filled as close_price_usd,
        is_trading_day
    from {{ ref('int_prices_filled') }}
),

with_lag as (
    select
        price_date,
        ticker,
        close_price_usd,
        is_trading_day,
        lag(close_price_usd) over (
            partition by ticker
            order by price_date
        ) as prev_close_price_usd
    from prices
),

with_returns as (
    select
        price_date,
        ticker,
        close_price_usd,
        is_trading_day,
        prev_close_price_usd,
        round(
            ((close_price_usd - prev_close_price_usd) / nullif(prev_close_price_usd, 0)) * 100.0,
            4
        ) as daily_return_pct
    from with_lag
)

select
    md5(price_date::text || '|' || ticker) as daily_price_id,
    price_date,
    ticker,
    close_price_usd,
    is_trading_day,
    prev_close_price_usd,
    daily_return_pct,
    round(
        avg(close_price_usd) over (
            partition by ticker
            order by price_date
            rows between 6 preceding and current row
        ),
        4
    ) as ma_7d_usd,
    round(
        avg(close_price_usd) over (
            partition by ticker
            order by price_date
            rows between 29 preceding and current row
        ),
        4
    ) as ma_30d_usd,
    round(
        stddev_samp(daily_return_pct) over (
            partition by ticker
            order by price_date
            rows between 29 preceding and current row
        ),
        4
    ) as volatility_30d_pct
from with_returns
