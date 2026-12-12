with daily_trades as (
    select
        trade_date,
        ticker,
        sum(signed_quantity) as net_quantity,
        sum(case when side = 'BUY' then quantity else 0 end) as buy_quantity,
        sum(case when side = 'BUY' then gross_amount_usd else 0 end) as buy_cost_usd
    from {{ ref('stg_transactions') }}
    group by trade_date, ticker
),

first_trade as (
    select
        ticker,
        min(trade_date) as min_trade_date
    from {{ ref('stg_transactions') }}
    group by ticker
),

calendar as (
    select date_day
    from {{ ref('int_date_spine') }}
),

assets as (
    select ticker
    from {{ ref('stg_assets') }}
),

daily_grid as (
    select
        c.date_day,
        a.ticker,
        coalesce(dt.net_quantity, 0)::numeric(18, 6) as net_quantity,
        coalesce(dt.buy_quantity, 0)::numeric(18, 6) as buy_quantity,
        coalesce(dt.buy_cost_usd, 0)::numeric(18, 6) as buy_cost_usd
    from calendar c
    cross join assets a
    inner join first_trade ft
        on a.ticker = ft.ticker
        and c.date_day >= ft.min_trade_date
    left join daily_trades dt
        on c.date_day = dt.trade_date
        and a.ticker = dt.ticker
),

running_totals as (
    select
        date_day,
        ticker,
        sum(net_quantity) over (
            partition by ticker
            order by date_day
            rows between unbounded preceding and current row
        ) as shares_held,
        sum(buy_quantity) over (
            partition by ticker
            order by date_day
            rows between unbounded preceding and current row
        ) as cumulative_buy_shares,
        sum(buy_cost_usd) over (
            partition by ticker
            order by date_day
            rows between unbounded preceding and current row
        ) as cumulative_buy_cost_usd
    from daily_grid
)

select
    md5(date_day::text || '|' || ticker) as position_day_id,
    date_day,
    ticker,
    shares_held::numeric(18, 6) as shares_held,
    cumulative_buy_shares::numeric(18, 6) as cumulative_buy_shares,
    cumulative_buy_cost_usd::numeric(18, 6) as cumulative_buy_cost_usd,
    (cumulative_buy_cost_usd / nullif(cumulative_buy_shares, 0))::numeric(18, 6) as avg_cost_per_share_usd,
    (shares_held * (cumulative_buy_cost_usd / nullif(cumulative_buy_shares, 0)))::numeric(18, 6) as cost_basis_usd
from running_totals
