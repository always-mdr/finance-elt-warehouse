with calendar as (
    select date_day
    from {{ ref('int_date_spine') }}
),

assets as (
    select ticker
    from {{ ref('stg_assets') }}
),

prices as (
    select
        price_date,
        ticker,
        close_price
    from {{ ref('stg_market_prices') }}
),

joined as (
    select
        c.date_day,
        a.ticker,
        p.close_price,
        (p.close_price is not null) as is_trading_day,
        count(p.close_price) over (
            partition by a.ticker
            order by c.date_day
            rows between unbounded preceding and current row
        ) as price_grp
    from calendar c
    cross join assets a
    left join prices p
        on c.date_day = p.price_date
        and a.ticker = p.ticker
),

filled as (
    select
        md5(date_day::text || '|' || ticker) as price_day_id,
        date_day,
        ticker,
        is_trading_day,
        first_value(close_price) over (
            partition by ticker, price_grp
            order by date_day
        ) as close_price_filled
    from joined
)

select
    price_day_id,
    date_day,
    ticker,
    is_trading_day,
    close_price_filled::numeric(18, 6) as close_price_filled
from filled
where close_price_filled is not null
