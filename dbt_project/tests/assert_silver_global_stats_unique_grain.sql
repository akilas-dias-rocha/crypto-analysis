-- Grain único da silver global_stats: uma linha por (vs_currency, dt).
select
    vs_currency,
    dt,
    count(*) as total_linhas
from {{ ref('silver_coingecko_global_stats') }}
group by 1, 2
having count(*) > 1
