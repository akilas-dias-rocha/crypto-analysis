-- Grain único da silver coins_markets: uma linha por (coin_id, vs_currency, dt).
select
    coin_id,
    vs_currency,
    dt,
    count(*) as total_linhas
from {{ ref('silver_coingecko_coins_markets') }}
group by 1, 2, 3
having count(*) > 1
