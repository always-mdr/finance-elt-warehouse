with source as (
    select * from {{ source('raw', 'fx_rates') }}
)

select
    rate_date::date as rate_date,
    upper(trim(base_currency)) as base_currency,
    upper(trim(quote_currency)) as quote_currency,
    exchange_rate::numeric(18, 6) as exchange_rate,
    loaded_at
from source
where exchange_rate is not null
