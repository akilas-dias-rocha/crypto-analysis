-- Grain único do mart gold de ranking: uma linha por (dt, coin_id, vs_currency).
select
    dt,
    coin_id,
    vs_currency,
    count(*) as total_linhas
from {{ ref('mart_daily_coin_ranking') }}
group by 1, 2, 3
having count(*) > 1
