-- Silver: tipagem explícita, normalização e deduplicação por
-- (coin_id, vs_currency, dt) mantendo a extração mais recente.
{{ config(
    materialized='external',
    format='parquet',
    location='s3://silver/coingecko_price/silver_coingecko_price.parquet'
) }}
with source as (

    select * from {{ ref('bronze_coingecko_simple_price') }}

),

typed as (

    select
        cast(coin_id as varchar) as coin_id,
        cast(vs_currency as varchar) as vs_currency,
        cast(price as double) as price,
        cast(market_cap as double) as market_cap,
        cast(vol_24h as double) as vol_24h,
        cast(change_24h as double) as change_24h,
        case
            when last_updated_at is null then cast(null as timestamp)
            else to_timestamp(cast(last_updated_at as bigint)) at time zone 'UTC'
        end as last_updated_at,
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
            order by extracted_at desc, last_updated_at desc
        ) as linha_rn
    from typed

)

select
    coin_id,
    vs_currency,
    price,
    market_cap,
    vol_24h,
    change_24h,
    last_updated_at,
    extracted_at,
    source_url,
    dt
from deduplicated
where linha_rn = 1
