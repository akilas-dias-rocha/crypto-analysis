-- Grain único do mart gold de visão geral: uma linha por (dt, vs_currency).
select
    dt,
    vs_currency,
    count(*) as total_linhas
from {{ ref('mart_daily_market_overview') }}
group by 1, 2
having count(*) > 1
