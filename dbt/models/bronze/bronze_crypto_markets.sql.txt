{{
  config(
    materialized = 'incremental',
    unique_key = ['id', '_loaded_at'],
    on_schema_change = 'append_new_columns',
  )
}}

select
    id,
    symbol,
    name,
    current_price,
    market_cap,
    market_cap_rank,
    fully_diluted_valuation,
    total_volume,
    high_24h,
    low_24h,
    price_change_24h,
    price_change_percentage_24h,
    price_change_percentage_1h_in_currency  as price_change_percentage_1h,
    price_change_percentage_7d_in_currency  as price_change_percentage_7d,
    market_cap_change_24h,
    market_cap_change_percentage_24h,
    circulating_supply,
    total_supply,
    max_supply,
    ath,
    ath_change_percentage,
    cast(ath_date as timestamp)             as ath_date,
    atl,
    atl_change_percentage,
    cast(atl_date as timestamp)             as atl_date,
    cast(last_updated as timestamp)         as last_updated,
    _loaded_at,
    _source,
    _batch_id

from {{ source('bronze_raw', 'crypto_coin_markets') }}

{% if is_incremental() %}
where _loaded_at > (select max(_loaded_at) from {{ this }})
{% endif %}