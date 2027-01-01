-- Gold: mart de ranking diário de moedas com grain (dt, coin_id, vs_currency).
-- Upsert via delete+insert por unique_key: reexecuções do mesmo dt
-- substituem as linhas sem duplicar. O post_hook exporta o estado atual
-- da tabela para o Parquet único do bucket gold (consumo do Evidence).
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['coin_id', 'vs_currency', 'dt'],
    on_schema_change='append_new_columns',
    post_hook="copy (select * from {{ this }} order by dt, rank, coin_id) to 's3://gold/marts/mart_daily_coin_ranking.parquet' (format parquet)"
) }}

select
    dt,
    coin_id,
    symbol,
    name,
    vs_currency,
    rank,
    price,
    market_cap,
    volume_24h,
    change_24h_pct,
    high_24h,
    low_24h,
    circulating_supply,
    total_supply,
    max_supply,
    ath,
    ath_change_pct,
    last_updated,
    sparkline_in_7d,
    extracted_at as source_extracted_at,
    {{ dbt.current_timestamp() }} as dbt_updated_at
from {{ ref('silver_coingecko_coins_markets') }}
