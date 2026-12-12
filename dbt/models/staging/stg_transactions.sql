with source as (
    select * from {{ ref('portfolio_transactions') }}
)

select
    trim(transaction_id) as transaction_id,
    trade_date::date as trade_date,
    upper(trim(ticker)) as ticker,
    upper(trim(side)) as side,
    quantity::numeric(18, 6) as quantity,
    case
        when upper(trim(side)) = 'BUY' then quantity::numeric(18, 6)
        else -quantity::numeric(18, 6)
    end as signed_quantity,
    trade_price_usd::numeric(18, 6) as trade_price_usd,
    (quantity * trade_price_usd)::numeric(18, 6) as gross_amount_usd,
    trim(account) as account
from source
