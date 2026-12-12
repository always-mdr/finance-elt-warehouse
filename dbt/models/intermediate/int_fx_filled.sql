with calendar as (
    select date_day
    from {{ ref('int_date_spine') }}
),

currencies as (
    select distinct
        base_currency,
        quote_currency
    from {{ ref('stg_fx_rates') }}
),

fx as (
    select
        rate_date,
        base_currency,
        quote_currency,
        exchange_rate
    from {{ ref('stg_fx_rates') }}
),

joined as (
    select
        c.date_day,
        cur.base_currency,
        cur.quote_currency,
        f.exchange_rate,
        (f.exchange_rate is not null) as is_published_day,
        count(f.exchange_rate) over (
            partition by cur.base_currency, cur.quote_currency
            order by c.date_day
            rows between unbounded preceding and current row
        ) as fx_grp
    from calendar c
    cross join currencies cur
    left join fx f
        on c.date_day = f.rate_date
        and cur.base_currency = f.base_currency
        and cur.quote_currency = f.quote_currency
),

filled as (
    select
        md5(date_day::text || '|' || base_currency || '|' || quote_currency) as fx_day_id,
        date_day,
        base_currency,
        quote_currency,
        is_published_day,
        first_value(exchange_rate) over (
            partition by base_currency, quote_currency, fx_grp
            order by date_day
        ) as exchange_rate_filled
    from joined
)

select
    fx_day_id,
    date_day,
    base_currency,
    quote_currency,
    is_published_day,
    exchange_rate_filled::numeric(18, 6) as exchange_rate_filled
from filled
where exchange_rate_filled is not null
