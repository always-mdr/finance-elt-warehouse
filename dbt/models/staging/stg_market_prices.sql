with source as (
    select * from {{ source('raw', 'market_prices') }}
)

select
    price_date::date as price_date,
    upper(trim(ticker)) as ticker,
    open_price::numeric(18, 6) as open_price,
    high_price::numeric(18, 6) as high_price,
    low_price::numeric(18, 6) as low_price,
    close_price::numeric(18, 6) as close_price,
    volume::bigint as volume,
    upper(trim(currency)) as currency,
    loaded_at
from source
where close_price is not null
