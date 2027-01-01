-- Consistência gold x silver do mart de ranking: o mart deve refletir
-- exatamente as linhas da silver (upsert completo). Se divergir, há drift
-- (ex.: linhas removidas da silver que permaneceram no gold; resolver
-- com --full-refresh).
select 1
where (select count(*) from {{ ref('silver_coingecko_coins_markets') }})
   <> (select count(*) from {{ ref('mart_daily_coin_ranking') }})
