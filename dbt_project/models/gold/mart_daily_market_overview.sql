-- Gold: mart de visão geral do mercado com grain (dt, vs_currency).
-- Upsert via delete+insert por unique_key: reexecuções do mesmo dt
-- substituem as linhas sem duplicar. O post_hook exporta o estado atual
-- da tabela para o Parquet único do bucket gold (consumo do Evidence).
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['vs_currency', 'dt'],
    on_schema_change='append_new_columns',
    post_hook="copy (select * from {{ this }} order by dt, vs_currency) to 's3://gold/marts/mart_daily_market_overview.parquet' (format parquet)"
) }}

select
    dt,
    vs_currency,
    total_market_cap,
    total_volume_24h,
    btc_dominance,
    eth_dominance,
    market_cap_change_24h_pct,
    active_cryptocurrencies,
    markets,
    ongoing_icos,
    ended_icos,
    updated_at as source_updated_at,
    extracted_at as source_extracted_at,
    {{ dbt.current_timestamp() }} as dbt_updated_at
from {{ ref('silver_coingecko_global_stats') }}
