with positions as (
    select
        date_day as valuation_date,
        ticker,
        shares_held,
        cost_basis_usd
    from {{ ref('int_daily_positions') }}
    where shares_held > 0
),

prices as (
    select
        date_day as valuation_date,
        ticker,
        close_price_filled as close_price_usd
    from {{ ref('int_prices_filled') }}
),

fx_pivoted as (
    select
        date_day as valuation_date,
        max(case when quote_currency = 'INR' then exchange_rate_filled end) as usd_to_inr_rate,
        max(case when quote_currency = 'EUR' then exchange_rate_filled end) as usd_to_eur_rate,
        max(case when quote_currency = 'GBP' then exchange_rate_filled end) as usd_to_gbp_rate
    from {{ ref('int_fx_filled') }}
    group by date_day
)

select
    md5(pos.valuation_date::text || '|' || pos.ticker) as portfolio_daily_id,
    pos.valuation_date,
    pos.ticker,
    pos.shares_held,
    p.close_price_usd,
    round(pos.shares_held * p.close_price_usd, 2) as market_value_usd,
    round(pos.cost_basis_usd, 2) as cost_basis_usd,
    round((pos.shares_held * p.close_price_usd) - pos.cost_basis_usd, 2) as unrealized_pnl_usd,
    round(
        (((pos.shares_held * p.close_price_usd) - pos.cost_basis_usd) / nullif(pos.cost_basis_usd, 0)) * 100.0,
        2
    ) as unrealized_pnl_pct,
    fx.usd_to_inr_rate,
    round((pos.shares_held * p.close_price_usd) * fx.usd_to_inr_rate, 2) as market_value_inr,
    fx.usd_to_eur_rate,
    round((pos.shares_held * p.close_price_usd) * fx.usd_to_eur_rate, 2) as market_value_eur,
    fx.usd_to_gbp_rate,
    round((pos.shares_held * p.close_price_usd) * fx.usd_to_gbp_rate, 2) as market_value_gbp
from positions pos
inner join prices p
    on pos.valuation_date = p.valuation_date
    and pos.ticker = p.ticker
inner join fx_pivoted fx
    on pos.valuation_date = fx.valuation_date
