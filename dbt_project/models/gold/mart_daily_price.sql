-- Gold: mart de cotação diária com grain (dt, coin_id, vs_currency).
-- Upsert via delete+insert por unique_key: reexecuções do mesmo dt
-- substituem as linhas sem duplicar. O post_hook exporta o estado atual
-- da tabela para o Parquet único do bucket gold (consumo do Evidence).
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['coin_id', 'vs_currency', 'dt'],
    on_schema_change='append_new_columns',
    post_hook="copy (select * from {{ this }} order by dt, coin_id) to 's3://gold/marts/mart_daily_price.parquet' (format parquet)"
) }}

select
    dt,
    coin_id,
    vs_currency,
    price,
    market_cap,
    vol_24h,
    change_24h,
    last_updated_at,
    extracted_at as source_extracted_at,
    {{ dbt.current_timestamp() }} as dbt_updated_at
from {{ ref('silver_coingecko_price') }}
