select
    ticker,
    asset_name,
    asset_class,
    sector,
    quote_currency
from {{ ref('stg_assets') }}
