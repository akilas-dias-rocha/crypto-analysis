-- Market cap total positivo na silver de global_stats.
select *
from {{ ref('silver_coingecko_global_stats') }}
where total_market_cap is null
   or total_market_cap <= 0
