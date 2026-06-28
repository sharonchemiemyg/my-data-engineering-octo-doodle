{{
  config(
    materialized = 'incremental',
    unique_key = 'surrogate_key',
    on_schema_change = 'append_new_columns',
  )
}}

with source as (
    select * from {{ ref('bronze_crypto_markets') }}
    {% if is_incremental() %}
    where _loaded_at > (select max(_loaded_at) from {{ this }})
    {% endif %}
),

deduped as (
    select *,
        row_number() over (
            partition by id, date_trunc('hour', last_updated)
            order by _loaded_at desc
        ) as rn
    from source
    where id         is not null
      and symbol      is not null
      and current_price >= 0
),

final as (
    select
        {{ dbt_utils.generate_surrogate_key(['id', 'last_updated']) }} as surrogate_key,
        id              as coin_id,
        upper(symbol)   as symbol,
        name            as coin_name,
        current_price,
        market_cap,
        market_cap_rank,
        total_volume,
        high_24h,
        low_24h,
        price_change_24h,
        price_change_percentage_24h,
        price_change_percentage_1h,
        price_change_percentage_7d,
        circulating_supply,
        total_supply,
        max_supply,
        ath,
        ath_change_percentage,
        ath_date,
        last_updated,
        date_trunc('day', last_updated) as price_date,
        _loaded_at,
        _batch_id
    from deduped
    where rn = 1
)

select * from final