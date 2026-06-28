{{
  config(
    materialized = 'incremental',
    unique_key = 'surrogate_key',
  )
}}

with prices as (
    select * from {{ ref('silver_crypto_prices') }}
    {% if is_incremental() %}
    where _loaded_at > (select max(_loaded_at) from {{ this }})
    {% endif %}
),

dates as (select * from {{ ref('dim_date') }}),
currencies as (select * from {{ ref('dim_currency') }}),

daily as (
    select
        price_date,
        coin_id,
        symbol,
        coin_name,
        min(current_price)                  as daily_low,
        max(current_price)                  as daily_high,
        first_value(current_price) over (
            partition by coin_id, price_date order by last_updated
        )                                   as daily_open,
        last_value(current_price) over (
            partition by coin_id, price_date order by last_updated
            rows between unbounded preceding and unbounded following
        )                                   as daily_close,
        avg(current_price)                  as daily_avg_price,
        max(total_volume)                   as daily_volume_usd,
        max(market_cap)                     as daily_market_cap,
        max(market_cap_rank)                as market_cap_rank,
        avg(price_change_percentage_24h)    as avg_price_change_pct_24h,
        max(_loaded_at)                     as _loaded_at
    from prices
    group by price_date, coin_id, symbol, coin_name, last_updated, current_price
)

select
    {{ dbt_utils.generate_surrogate_key(['price_date', 'coin_id']) }} as surrogate_key,
    d.date_key,
    cur.currency_key,
    daily.coin_id,
    daily.symbol,
    daily.coin_name,
    daily.price_date,
    daily.daily_open,
    daily.daily_high,
    daily.daily_low,
    daily.daily_close,
    daily.daily_avg_price,
    daily.daily_volume_usd,
    daily.daily_market_cap,
    daily.market_cap_rank,
    daily.avg_price_change_pct_24h,
    daily._loaded_at

from daily
left join dates   d   on d.full_date = daily.price_date
left join currencies cur on cur.currency_code = 'USD'