with bounds as (
    select
        min(price_date) as min_date,
        max(price_date) as max_date
    from {{ ref('stg_market_prices') }}
)

select
    gs::date as date_day
from bounds,
    generate_series(bounds.min_date, bounds.max_date, interval '1 day') as gs
