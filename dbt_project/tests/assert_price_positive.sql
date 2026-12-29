-- Nenhuma linha com preço nulo ou não positivo na silver.
select *
from {{ ref('silver_coingecko_price') }}
where price is null
   or price <= 0
