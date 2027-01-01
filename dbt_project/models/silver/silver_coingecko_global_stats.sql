-- Silver: tipagem explícita, normalização e deduplicação por
-- (vs_currency, dt) mantendo a extração mais recente.
{{ config(
    materialized='external',
    format='parquet',
    location='s3://silver/coingecko_global_stats/silver_coingecko_global_stats.parquet'
) }}
with source as (

    select * from {{ ref('bronze_coingecko_global_stats') }}

),

typed as (

    select
        cast(vs_currency as varchar) as vs_currency,
        cast(total_market_cap as double) as total_market_cap,
        cast(total_volume_24h as double) as total_volume_24h,
        cast(btc_dominance as double) as btc_dominance,
        cast(eth_dominance as double) as eth_dominance,
        cast(market_cap_change_24h_pct as double) as market_cap_change_24h_pct,
        cast(active_cryptocurrencies as bigint) as active_cryptocurrencies,
        cast(markets as bigint) as markets,
        cast(ongoing_icos as bigint) as ongoing_icos,
        cast(ended_icos as bigint) as ended_icos,
        case
            when updated_at is null then cast(null as timestamp)
            else to_timestamp(cast(updated_at as bigint)) at time zone 'UTC'
        end as updated_at,
        case
            when extracted_at is null then cast(null as timestamp)
            else cast(extracted_at as timestamptz) at time zone 'UTC'
        end as extracted_at,
        cast(source_url as varchar) as source_url,
        cast(dt as date) as dt
    from source
    where vs_currency is not null
      and total_market_cap is not null
      and total_market_cap > 0

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by vs_currency, dt
            order by extracted_at desc, updated_at desc
        ) as linha_rn
    from typed

)

select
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
    updated_at,
    extracted_at,
    source_url,
    dt
from deduplicated
where linha_rn = 1
