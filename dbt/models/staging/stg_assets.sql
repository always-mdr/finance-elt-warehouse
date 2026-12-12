with source as (
    select * from {{ ref('asset_metadata') }}
)

select
    upper(trim(ticker)) as ticker,
    trim(asset_name) as asset_name,
    trim(asset_class) as asset_class,
    trim(sector) as sector,
    upper(trim(quote_currency)) as quote_currency
from source
