{{
  config(materialized = 'table')
}}

with currencies as (
    select distinct
        to_currency     as currency_code,
        _loaded_at
    from {{ ref('bronze_exchange_rates') }}
    union
    select 'USD', current_timestamp
),

enriched as (
    select
        {{ dbt_utils.generate_surrogate_key(['currency_code']) }} as currency_key,
        currency_code,
        case currency_code
            when 'USD' then 'US Dollar'
            when 'EUR' then 'Euro'
            when 'GBP' then 'British Pound'
            when 'JPY' then 'Japanese Yen'
            when 'KES' then 'Kenyan Shilling'
            when 'CHF' then 'Swiss Franc'
            when 'AUD' then 'Australian Dollar'
            when 'CAD' then 'Canadian Dollar'
            when 'CNY' then 'Chinese Yuan'
            when 'INR' then 'Indian Rupee'
            else currency_code
        end as currency_name,
        case currency_code
            when 'USD' then '$'
            when 'EUR' then '€'
            when 'GBP' then '£'
            when 'JPY' then '¥'
            when 'KES' then 'KSh'
            when 'CHF' then 'Fr'
            when 'AUD' then 'A$'
            when 'CAD' then 'C$'
            when 'CNY' then '¥'
            when 'INR' then '₹'
            else null
        end as currency_symbol,
        case currency_code
            when 'USD' then 'US'
            when 'EUR' then 'EU'
            when 'GBP' then 'GB'
            when 'JPY' then 'JP'
            when 'KES' then 'KE'
            when 'CHF' then 'CH'
            when 'AUD' then 'AU'
            when 'CAD' then 'CA'
            when 'CNY' then 'CN'
            when 'INR' then 'IN'
            else null
        end as country_code
    from currencies
)

select * from enriched