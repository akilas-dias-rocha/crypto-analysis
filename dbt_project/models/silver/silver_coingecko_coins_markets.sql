-- Silver: tipagem explícita, normalização e deduplicação por
-- (coin_id, vs_currency, dt) mantendo a extração mais recente.
-- sparkline_in_7d é preservado como lista double[] (Parquet/DuckDB).
{{ config(
    materialized='external',
    format='parquet',
    location='s3://silver/coingecko_coins_markets/silver_coingecko_coins_markets.parquet'
) }}
with source as (

    select * from {{ ref('bronze_coingecko_coins_markets') }}

),

typed as (

    select
        cast(coin_id as varchar) as coin_id,
        cast(symbol as varchar) as symbol,
        cast(name as varchar) as name,
        cast(vs_currency as varchar) as vs_currency,
        cast(rank as bigint) as rank,
        cast(price as double) as price,
        cast(market_cap as double) as market_cap,
        cast(volume_24h as double) as volume_24h,
        cast(change_24h_pct as double) as change_24h_pct,
        cast(high_24h as double) as high_24h,
        cast(low_24h as double) as low_24h,
        cast(circulating_supply as double) as circulating_supply,
        cast(total_supply as double) as total_supply,
        cast(max_supply as double) as max_supply,
        cast(ath as double) as ath,
        cast(ath_change_pct as double) as ath_change_pct,
        case
            when last_updated is null then cast(null as timestamp)
            else cast(last_updated as timestamp)
        end as last_updated,
        case
            when sparkline_in_7d is null then cast(null as double[])
            else cast(sparkline_in_7d as double[])
        end as sparkline_in_7d,
        case
            when extracted_at is null then cast(null as timestamp)
            else cast(extracted_at as timestamptz) at time zone 'UTC'
        end as extracted_at,
        cast(source_url as varchar) as source_url,
        cast(dt as date) as dt
    from source
    where coin_id is not null
      and price is not null
      and price > 0

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by coin_id, vs_currency, dt
            order by extracted_at desc, last_updated desc
        ) as linha_rn
    from typed

)

select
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
    extracted_at,
    source_url,
    dt
from deduplicated
where linha_rn = 1
