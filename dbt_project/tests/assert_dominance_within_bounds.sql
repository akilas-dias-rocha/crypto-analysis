-- Dominância BTC/ETH dentro dos limites válidos (0 a 100%) na silver.
select *
from {{ ref('silver_coingecko_global_stats') }}
where btc_dominance is null
   or btc_dominance < 0
   or btc_dominance > 100
   or eth_dominance is null
   or eth_dominance < 0
   or eth_dominance > 100
