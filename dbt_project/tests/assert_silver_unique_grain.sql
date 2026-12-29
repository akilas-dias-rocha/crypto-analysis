-- Grain único da silver: uma linha por (coin_id, vs_currency, dt).
select
    coin_id,
    vs_currency,
    dt,
    count(*) as total_linhas
from {{ ref('silver_coingecko_price') }}
group by 1, 2, 3
having count(*) > 1
