-- Consistência gold x silver do mart de visão geral: o mart deve
-- refletir exatamente as linhas da silver (upsert completo). Se divergir,
-- há drift (ex.: linhas removidas da silver que permaneceram no gold;
-- resolver com --full-refresh).
select 1
where (select count(*) from {{ ref('silver_coingecko_global_stats') }})
   <> (select count(*) from {{ ref('mart_daily_market_overview') }})
