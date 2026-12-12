select
    position_day_id,
    date_day,
    ticker,
    shares_held
from {{ ref('int_daily_positions') }}
where shares_held < 0
